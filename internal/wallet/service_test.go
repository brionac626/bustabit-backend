package wallet_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/brionac626/payment-mock-service/pkg/mockpay"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/payment"
	"github.com/brionac626/bustabit-backend/internal/realtime"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
	"github.com/brionac626/bustabit-backend/internal/wallet"
)

type spyBus struct {
	mu     sync.Mutex
	events []realtime.Event
}

func (b *spyBus) Broadcast(context.Context, realtime.Event) error { return nil }
func (b *spyBus) SendToUser(_ context.Context, _ string, evt realtime.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, evt)
	return nil
}

func (b *spyBus) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.events)
}

type fakeProvider struct {
	secret          string
	now             func() time.Time
	failNextPayout  bool
	lastSimDeposit  payment.SimulateDepositRequest
	lastCreatePoReq payment.PayoutRequest
	lastDepReq      payment.DepositRequest
	adapter         *payment.MockPayAdapter
}

func (f *fakeProvider) CreateDeposit(_ context.Context, req payment.DepositRequest) (payment.DepositResult, error) {
	f.lastDepReq = req
	return payment.DepositResult{
		SessionID:   "sess_" + req.TxID,
		Status:      "PENDING",
		CheckoutURL: "http://localhost:8081/checkout/sess_" + req.TxID,
	}, nil
}

func (f *fakeProvider) SimulateDeposit(_ context.Context, _ string, req payment.SimulateDepositRequest) error {
	f.lastSimDeposit = req
	return nil
}

func (f *fakeProvider) CreatePayout(_ context.Context, req payment.PayoutRequest) (payment.PayoutResult, error) {
	f.lastCreatePoReq = req
	if f.failNextPayout {
		return payment.PayoutResult{}, errors.New("upstream payout rejected")
	}
	return payment.PayoutResult{
		PayoutID: "po_" + req.TxID,
		Status:   "PENDING",
	}, nil
}

func (f *fakeProvider) SimulatePayout(context.Context, string, payment.SimulatePayoutRequest) error {
	return nil
}

func (f *fakeProvider) VerifyWebhook(rawBody []byte, headers map[string]string) (payment.WebhookEvent, error) {
	return f.adapter.VerifyWebhook(rawBody, headers)
}

func TestWalletServiceEndToEndFlowAndReconciliation(t *testing.T) {
	ctx := context.Background()
	const secret = "m3-wallet-test-secret"
	fixedNow := time.Date(2026, 12, 30, 14, 0, 0, 0, time.UTC)

	store, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	user := domain.User{ID: "usr_e2e_1", Username: "AliceM3", IsGuest: true, Currency: domain.CurrencyUSD}
	if _, err := store.CreateUserWithToken(ctx, user, "", 10000); err != nil {
		t.Fatalf("create user: %v", err)
	}

	bus := &spyBus{}
	prov := &fakeProvider{
		secret: secret,
		now:    func() time.Time { return fixedNow },
		adapter: payment.NewMockPayAdapter(payment.MockPayConfig{
			BaseURL:       "http://localhost:8081",
			APIKey:        "api-key",
			WebhookSecret: secret,
			Clock:         func() time.Time { return fixedNow },
		}),
	}
	svc := wallet.New(store, prov, bus, wallet.Config{
		WebhookURL: "http://localhost:8080/api/v1/webhooks/payment",
		ReturnURL:  "http://localhost:5173/?wallet=return",
	})

	// 1. Initiate instant_success deposit with duplicateDeliveryCount=3.
	depTx, err := svc.CreateDeposit(ctx, user.ID, wallet.CreateDepositInput{
		AmountMinor:    5000,
		SimulateMode:   "instant_success",
		IdempotencyKey: "dep-key-1",
		Fault:          &payment.FaultConfig{DuplicateDeliveryCount: 3},
	})
	if err != nil {
		t.Fatalf("CreateDeposit failed: %v", err)
	}
	if prov.lastSimDeposit.Action != "succeed" || prov.lastSimDeposit.DuplicateDeliveryCount != 3 {
		t.Fatalf("unexpected simulate deposit request: %+v", prov.lastSimDeposit)
	}

	// Simulate 3 duplicate deliveries of payment.succeeded.
	depBody := []byte(`{"eventId":"evt_dep_dup","eventType":"payment.succeeded","sessionId":"` + depTx.ProviderRefID + `","orderId":"` + depTx.TxID + `","amount":{"amountMinor":5000,"currency":"USD"}}`)
	depHeaders := map[string]string{
		mockpay.HeaderEventID:   "evt_dep_dup",
		mockpay.HeaderSignature: mockpay.SignPayload(secret, fixedNow, depBody),
	}
	for i := 0; i < 3; i++ {
		res, wErr := svc.HandleWebhook(ctx, depBody, depHeaders)
		if wErr != nil {
			t.Fatalf("deposit webhook %d failed: %v", i, wErr)
		}
		if i == 0 && (!res.BalanceChanged || res.BalanceAfterMinor != 15000) {
			t.Fatalf("first deposit delivery should credit to 15000: %+v", res)
		}
		if i > 0 && (!res.AlreadyProcessed || res.BalanceChanged) {
			t.Fatalf("duplicate deposit delivery %d should be ignored: %+v", i, res)
		}
	}

	// 2. Corrupt signature rejected with ErrInvalidWebhookSignature (balance unchanged).
	badBody := []byte(`{"eventId":"evt_bad_sig","eventType":"payment.succeeded","sessionId":"sess_x","orderId":"` + depTx.TxID + `","amount":{"amountMinor":5000,"currency":"USD"}}`)
	_, err = svc.HandleWebhook(ctx, badBody, map[string]string{
		mockpay.HeaderEventID:   "evt_bad_sig",
		mockpay.HeaderSignature: mockpay.SignPayload("bad-secret", fixedNow, badBody),
	})
	if !errors.Is(err, payment.ErrInvalidWebhookSignature) {
		t.Fatalf("expected ErrInvalidWebhookSignature, got %v", err)
	}

	// 3. Simulate bet & win on ledger (+1500 net).
	if _, err := store.ApplyEntry(ctx, ledger.Entry{UserID: user.ID, Kind: ledger.EntryBetWager, DeltaMinor: -1000, Currency: domain.CurrencyUSD, RefID: "bet_1"}); err != nil {
		t.Fatalf("wager failed: %v", err)
	}
	if _, err := store.ApplyEntry(ctx, ledger.Entry{UserID: user.ID, Kind: ledger.EntryBetWin, DeltaMinor: 2500, Currency: domain.CurrencyUSD, RefID: "bet_1"}); err != nil {
		t.Fatalf("win failed: %v", err)
	}
	// Balance should now be 16500.

	// 4. Withdrawal with failed payout webhook -> freeze then auto-refund (with duplicate deliveries).
	wdFailTx, err := svc.CreateWithdrawal(ctx, user.ID, wallet.CreateWithdrawalInput{
		AmountMinor:    4000,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "wd-key-fail",
		Fault:          &payment.FaultConfig{AutoOutcome: "failed", DuplicateDeliveryCount: 2},
	})
	if err != nil {
		t.Fatalf("CreateWithdrawal failed: %v", err)
	}
	if prov.lastCreatePoReq.Fault == nil || prov.lastCreatePoReq.Fault.AutoOutcomeDelayMs != 250 {
		t.Fatalf("expected default autoOutcomeDelayMs=250, got %+v", prov.lastCreatePoReq.Fault)
	}
	balAfterFreeze, _ := store.GetBalance(ctx, user.ID)
	if balAfterFreeze != 12500 {
		t.Fatalf("expected frozen balance 12500, got %d", balAfterFreeze)
	}
	wdFailBody := []byte(`{"eventId":"evt_wd_fail_dup","eventType":"payout.failed","payoutId":"` + wdFailTx.ProviderRefID + `","referenceId":"` + wdFailTx.TxID + `","amount":{"amountMinor":4000,"currency":"USD"},"destination":{"type":"bank_account","label":"Demo Bank ****1234"},"failureCode":"bank_rejected","failureReason":"closed account"}`)
	wdFailHeaders := map[string]string{
		mockpay.HeaderEventID:   "evt_wd_fail_dup",
		mockpay.HeaderSignature: mockpay.SignPayload(secret, fixedNow, wdFailBody),
	}
	for i := 0; i < 2; i++ {
		res, wErr := svc.HandleWebhook(ctx, wdFailBody, wdFailHeaders)
		if wErr != nil {
			t.Fatalf("payout.failed webhook %d failed: %v", i, wErr)
		}
		if i == 0 && (!res.BalanceChanged || res.BalanceAfterMinor != 16500) {
			t.Fatalf("first payout.failed should refund to 16500: %+v", res)
		}
		if i > 0 && (!res.AlreadyProcessed || res.BalanceChanged) {
			t.Fatalf("duplicate payout.failed should be ignored: %+v", res)
		}
	}

	// 5. Withdrawal where PSP CreatePayout fails synchronously -> automatic rollback refund.
	prov.failNextPayout = true
	_, err = svc.CreateWithdrawal(ctx, user.ID, wallet.CreateWithdrawalInput{
		AmountMinor:    3000,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "wd-key-sync-err",
	})
	if !errors.Is(err, wallet.ErrProviderUnavailable) {
		t.Fatalf("expected ErrProviderUnavailable, got %v", err)
	}
	prov.failNextPayout = false
	balAfterSyncRollback, _ := store.GetBalance(ctx, user.ID)
	if balAfterSyncRollback != 16500 {
		t.Fatalf("expected rollback balance 16500, got %d", balAfterSyncRollback)
	}

	// 6. Successful withdrawal.
	wdOkTx, err := svc.CreateWithdrawal(ctx, user.ID, wallet.CreateWithdrawalInput{
		AmountMinor:    1500,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "wd-key-ok",
		Fault:          &payment.FaultConfig{AutoOutcome: "succeeded"},
	})
	if err != nil {
		t.Fatalf("CreateWithdrawal ok failed: %v", err)
	}
	wdOkBody := []byte(`{"eventId":"evt_wd_ok","eventType":"payout.succeeded","payoutId":"` + wdOkTx.ProviderRefID + `","referenceId":"` + wdOkTx.TxID + `","amount":{"amountMinor":1500,"currency":"USD"},"destination":{"type":"bank_account","label":"Demo Bank ****1234"}}`)
	if _, err := svc.HandleWebhook(ctx, wdOkBody, map[string]string{
		mockpay.HeaderEventID:   "evt_wd_ok",
		mockpay.HeaderSignature: mockpay.SignPayload(secret, fixedNow, wdOkBody),
	}); err != nil {
		t.Fatalf("payout.succeeded webhook failed: %v", err)
	}

	balFinal, sumFinal, ok, err := store.ReconcileUserBalance(ctx, user.ID)
	if err != nil || !ok || balFinal != 15000 || sumFinal != 15000 {
		t.Fatalf("reconcile mismatch: bal=%d sum=%d ok=%v err=%v", balFinal, sumFinal, ok, err)
	}
	if bus.count() < 5 {
		t.Fatalf("expected >= 5 wallet:balance_updated events pushed, got %d", bus.count())
	}
}
