package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/brionac626/payment-mock-service/pkg/mockpay"

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/httpapi"
	"github.com/brionac626/bustabit-backend/internal/payment"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
	"github.com/brionac626/bustabit-backend/internal/wallet"
)

type stubProvider struct {
	adapter        *payment.MockPayAdapter
	failNextPayout bool
}

func (s *stubProvider) CreateDeposit(_ context.Context, req payment.DepositRequest) (payment.DepositResult, error) {
	return payment.DepositResult{
		SessionID:   "sess_" + req.TxID,
		Status:      "PENDING",
		CheckoutURL: "http://localhost:8081/checkout/sess_" + req.TxID,
	}, nil
}

func (s *stubProvider) SimulateDeposit(context.Context, string, payment.SimulateDepositRequest) error {
	return nil
}

func (s *stubProvider) CreatePayout(_ context.Context, req payment.PayoutRequest) (payment.PayoutResult, error) {
	if s.failNextPayout {
		return payment.PayoutResult{}, errors.New("mock provider outage")
	}
	return payment.PayoutResult{PayoutID: "po_" + req.TxID, Status: "PENDING"}, nil
}

func (s *stubProvider) SimulatePayout(context.Context, string, payment.SimulatePayoutRequest) error {
	return nil
}

func (s *stubProvider) VerifyWebhook(rawBody []byte, headers map[string]string) (payment.WebhookEvent, error) {
	return s.adapter.VerifyWebhook(rawBody, headers)
}

func TestWalletHTTPAndWebhookEndpoints(t *testing.T) {
	ctx := context.Background()
	const secret = "http-webhook-secret"
	now := time.Now().UTC()

	store, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	authSvc := auth.New(store, 100000)
	prov := &stubProvider{
		adapter: payment.NewMockPayAdapter(payment.MockPayConfig{
			BaseURL:       "http://localhost:8081",
			APIKey:        "api-key",
			WebhookSecret: secret,
			Clock:         func() time.Time { return now },
		}),
	}
	walletSvc := wallet.New(store, prov, nil, wallet.Config{
		WebhookURL: "http://localhost:8080/api/v1/webhooks/payment",
		ReturnURL:  "http://localhost:5173/?wallet=return",
	})

	handler := httpapi.NewRouter(httpapi.Config{
		Store:         store,
		Auth:          authSvc,
		Wallet:        walletSvc,
		EngineStarted: true,
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Check health reports M3.
	healthResp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz failed: %v", err)
	}
	var healthBody struct {
		Milestone string `json:"milestone"`
	}
	_ = json.NewDecoder(healthResp.Body).Decode(&healthBody)
	_ = healthResp.Body.Close()
	if healthBody.Milestone != "M3" {
		t.Fatalf("expected milestone M3, got %q", healthBody.Milestone)
	}

	// Create guest user ($1,000.00 = 100000 minor).
	guestResp, err := http.Post(srv.URL+"/api/v1/auth/guest", "application/json", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatalf("guest auth failed: %v", err)
	}
	var authBody struct {
		Token string `json:"token"`
		User  struct {
			UserID string `json:"userId"`
		} `json:"user"`
	}
	_ = json.NewDecoder(guestResp.Body).Decode(&authBody)
	_ = guestResp.Body.Close()

	// 1. POST /api/v1/wallet/deposits -> 201 Created.
	depReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/wallet/deposits", bytes.NewReader([]byte(`{"amountMinor":5000,"simulateMode":"instant_success"}`)))
	depReq.Header.Set("Authorization", "Bearer "+authBody.Token)
	depReq.Header.Set("Content-Type", "application/json")
	depReq.Header.Set("Idempotency-Key", "http-dep-1")
	depResp, err := http.DefaultClient.Do(depReq)
	if err != nil || depResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 on deposit, got status=%v err=%v", depResp.StatusCode, err)
	}
	var depTx struct {
		TxID          string `json:"txId"`
		ProviderRefID string `json:"providerRefId"`
	}
	_ = json.NewDecoder(depResp.Body).Decode(&depTx)
	_ = depResp.Body.Close()

	// 2. Corrupt webhook signature -> 401 Unauthorized.
	badPayload := []byte(`{"eventId":"evt_bad","eventType":"payment.succeeded","sessionId":"` + depTx.ProviderRefID + `","orderId":"` + depTx.TxID + `","amount":{"amountMinor":5000,"currency":"USD"}}`)
	badReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/webhooks/payment", bytes.NewReader(badPayload))
	badReq.Header.Set("X-Payment-Event-Id", "evt_bad")
	badReq.Header.Set("X-Payment-Signature", mockpay.SignPayload("wrong-secret", now, badPayload))
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil || badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on corrupt signature, got status=%v err=%v", badResp.StatusCode, err)
	}
	_ = badResp.Body.Close()

	// 3. Stale timestamp webhook -> 401 Unauthorized.
	staleReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/webhooks/payment", bytes.NewReader(badPayload))
	staleReq.Header.Set("X-Payment-Event-Id", "evt_bad")
	staleReq.Header.Set("X-Payment-Signature", mockpay.SignPayload(secret, now.Add(-10*time.Minute), badPayload))
	staleResp, err := http.DefaultClient.Do(staleReq)
	if err != nil || staleResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on stale signature, got status=%v err=%v", staleResp.StatusCode, err)
	}
	_ = staleResp.Body.Close()

	// 4. Valid deposit webhook -> 200 OK (and duplicate -> 200 duplicate:true).
	okPayload := []byte(`{"eventId":"evt_ok_1","eventType":"payment.succeeded","sessionId":"` + depTx.ProviderRefID + `","orderId":"` + depTx.TxID + `","amount":{"amountMinor":5000,"currency":"USD"}}`)
	for i := 0; i < 2; i++ {
		wReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/webhooks/payment", bytes.NewReader(okPayload))
		wReq.Header.Set("X-Payment-Event-Id", "evt_ok_1")
		wReq.Header.Set("X-Payment-Signature", mockpay.SignPayload(secret, now, okPayload))
		wResp, err := http.DefaultClient.Do(wReq)
		if err != nil || wResp.StatusCode != http.StatusOK {
			t.Fatalf("webhook %d failed: status=%v err=%v", i, wResp.StatusCode, err)
		}
		var body struct {
			Duplicate bool `json:"duplicate"`
		}
		_ = json.NewDecoder(wResp.Body).Decode(&body)
		_ = wResp.Body.Close()
		if i == 0 && body.Duplicate {
			t.Fatalf("first webhook should not be duplicate")
		}
		if i == 1 && !body.Duplicate {
			t.Fatalf("second webhook should be duplicate")
		}
	}

	// 5. Insufficient withdrawal -> 409 Conflict.
	overReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/wallet/withdrawals", bytes.NewReader([]byte(`{"amountMinor":999999,"destination":"Demo Bank ****1234"}`)))
	overReq.Header.Set("Authorization", "Bearer "+authBody.Token)
	overReq.Header.Set("Content-Type", "application/json")
	overResp, err := http.DefaultClient.Do(overReq)
	if err != nil || overResp.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on insufficient balance, got status=%v err=%v", overResp.StatusCode, err)
	}
	_ = overResp.Body.Close()

	// 6. Synchronous PSP outage during withdrawal -> 502 Bad Gateway + auto-refund!
	prov.failNextPayout = true
	failReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/wallet/withdrawals", bytes.NewReader([]byte(`{"amountMinor":2000,"destination":"Demo Bank ****1234"}`)))
	failReq.Header.Set("Authorization", "Bearer "+authBody.Token)
	failReq.Header.Set("Content-Type", "application/json")
	failResp, err := http.DefaultClient.Do(failReq)
	if err != nil || failResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on provider error, got status=%v err=%v", failResp.StatusCode, err)
	}
	_ = failResp.Body.Close()
	prov.failNextPayout = false

	// 7. Verify ledger + transactions + reconciliation (balance == 105000).
	txReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/wallet/transactions", nil)
	txReq.Header.Set("Authorization", "Bearer "+authBody.Token)
	txResp, err := http.DefaultClient.Do(txReq)
	if err != nil || txResp.StatusCode != http.StatusOK {
		t.Fatalf("list transactions failed: status=%v err=%v", txResp.StatusCode, err)
	}
	var txList struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.NewDecoder(txResp.Body).Decode(&txList)
	_ = txResp.Body.Close()
	if len(txList.Items) != 2 {
		t.Fatalf("expected 2 wallet transactions, got %d", len(txList.Items))
	}

	ledReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/wallet/ledger?limit=20", nil)
	ledReq.Header.Set("Authorization", "Bearer "+authBody.Token)
	ledResp, err := http.DefaultClient.Do(ledReq)
	if err != nil || ledResp.StatusCode != http.StatusOK {
		t.Fatalf("list ledger failed: status=%v err=%v", ledResp.StatusCode, err)
	}
	_ = ledResp.Body.Close()

	bal, sum, ok, err := store.ReconcileUserBalance(ctx, authBody.User.UserID)
	if err != nil || !ok || bal != 105000 || sum != 105000 {
		t.Fatalf("reconcile failed: bal=%d sum=%d ok=%v err=%v", bal, sum, ok, err)
	}
}
