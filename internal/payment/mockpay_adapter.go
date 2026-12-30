package payment

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/brionac626/payment-mock-service/pkg/mockpay"
)

// MockPayConfig configures MockPayAdapter connecting to payment-mock-service.
type MockPayConfig struct {
	BaseURL       string
	PublicBaseURL string
	APIKey        string
	WebhookSecret string
	MaxSkew       time.Duration
	HTTPClient    *http.Client
	Clock         func() time.Time
}

// MockPayAdapter implements PaymentProvider using the official payment-mock-service pkg/mockpay SDK.
type MockPayAdapter struct {
	client        *mockpay.Client
	webhookSecret string
	maxSkew       time.Duration
	now           func() time.Time
}

var _ PaymentProvider = (*MockPayAdapter)(nil)

// NewMockPayAdapter constructs a MockPayAdapter targeting payment-mock-service.
func NewMockPayAdapter(cfg MockPayConfig) *MockPayAdapter {
	maxSkew := cfg.MaxSkew
	if maxSkew <= 0 {
		maxSkew = 5 * time.Minute
	}
	nowFn := cfg.Clock
	if nowFn == nil {
		nowFn = time.Now
	}

	opts := []mockpay.Option{
		mockpay.WithMaxSkew(maxSkew),
		mockpay.WithClock(nowFn),
	}
	if strings.TrimSpace(cfg.PublicBaseURL) != "" {
		opts = append(opts, mockpay.WithPublicBaseURL(cfg.PublicBaseURL))
	}
	if cfg.HTTPClient != nil {
		opts = append(opts, mockpay.WithHTTPClient(cfg.HTTPClient))
	}

	return &MockPayAdapter{
		client:        mockpay.NewClient(cfg.BaseURL, cfg.APIKey, cfg.WebhookSecret, opts...),
		webhookSecret: cfg.WebhookSecret,
		maxSkew:       maxSkew,
		now:           nowFn,
	}
}

// CreateDeposit creates a pay-in session on payment-mock-service.
func (a *MockPayAdapter) CreateDeposit(ctx context.Context, req DepositRequest) (DepositResult, error) {
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		idemKey = req.TxID
	}
	sess, err := a.client.CreateSession(ctx, mockpay.CreateSessionRequest{
		OrderID:     req.TxID,
		OrderNumber: req.OrderNumber,
		Amount: mockpay.Money{
			AmountMinor: req.AmountMinor,
			Currency:    req.Currency,
		},
		WebhookURL: req.WebhookURL,
		ReturnURL:  req.ReturnURL,
		Metadata: map[string]string{
			"userId":    req.UserID,
			"txId":      req.TxID,
			"direction": "deposit",
		},
		FaultConfig: toMockFault(req.Fault),
	}, mockpay.WithIdempotencyKey(idemKey))
	if err != nil {
		return DepositResult{}, fmt.Errorf("mockpay create session: %w", err)
	}
	return DepositResult{
		SessionID:   sess.SessionID,
		Status:      sess.Status,
		CheckoutURL: sess.CheckoutURL,
	}, nil
}

// SimulateDeposit triggers a simulated session outcome (e.g., "succeed", "fail_custom", "expire").
func (a *MockPayAdapter) SimulateDeposit(ctx context.Context, sessionID string, req SimulateDepositRequest) error {
	_, err := a.client.Simulate(ctx, sessionID, mockpay.SimulateRequest{
		Action:                 req.Action,
		FailureCode:            req.FailureCode,
		FailureReason:          req.FailureReason,
		DelayMs:                req.DelayMs,
		CorruptSignature:       req.CorruptSignature,
		DuplicateDeliveryCount: req.DuplicateDeliveryCount,
	})
	if err != nil {
		return fmt.Errorf("mockpay simulate session: %w", err)
	}
	return nil
}

// CreatePayout creates an outbound payout (withdrawal) on payment-mock-service.
func (a *MockPayAdapter) CreatePayout(ctx context.Context, req PayoutRequest) (PayoutResult, error) {
	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		idemKey = req.TxID
	}
	p, err := a.client.CreatePayout(ctx, mockpay.CreatePayoutRequest{
		ReferenceID: req.TxID,
		OrderNumber: req.OrderNumber,
		Amount: mockpay.Money{
			AmountMinor: req.AmountMinor,
			Currency:    req.Currency,
		},
		Destination: mockpay.PayoutDestination{
			Type:  "bank_account",
			Label: req.Destination,
		},
		WebhookURL: req.WebhookURL,
		Metadata: map[string]string{
			"userId":    req.UserID,
			"txId":      req.TxID,
			"direction": "withdraw",
		},
		FaultConfig: toMockFault(req.Fault),
	}, mockpay.WithIdempotencyKey(idemKey))
	if err != nil {
		return PayoutResult{}, fmt.Errorf("mockpay create payout: %w", err)
	}
	return PayoutResult{
		PayoutID: p.PayoutID,
		Status:   p.Status,
	}, nil
}

// SimulatePayout triggers a simulated payout state transition ("process", "succeed", "fail").
func (a *MockPayAdapter) SimulatePayout(ctx context.Context, payoutID string, req SimulatePayoutRequest) error {
	_, err := a.client.SimulatePayout(ctx, payoutID, mockpay.SimulatePayoutRequest{
		Action:                 req.Action,
		FailureCode:            req.FailureCode,
		FailureReason:          req.FailureReason,
		DelayMs:                req.DelayMs,
		CorruptSignature:       req.CorruptSignature,
		DuplicateDeliveryCount: req.DuplicateDeliveryCount,
	})
	if err != nil {
		return fmt.Errorf("mockpay simulate payout: %w", err)
	}
	return nil
}

// VerifyWebhook authenticates HMAC-SHA256 headers with replay-window enforcement and parses
// both Pay-in (payment.*) and Payout (payout.*) events sent to the unified webhook URL.
func (a *MockPayAdapter) VerifyWebhook(rawBody []byte, headers map[string]string) (WebhookEvent, error) {
	eventIDHeader := lookupHeader(headers, mockpay.HeaderEventID)
	if eventIDHeader == "" {
		return WebhookEvent{}, fmt.Errorf("%w: missing %s header", ErrInvalidWebhookSignature, mockpay.HeaderEventID)
	}
	sigHeader := lookupHeader(headers, mockpay.HeaderSignature)
	if err := mockpay.VerifySignature(a.webhookSecret, sigHeader, rawBody, a.now(), a.maxSkew); err != nil {
		return WebhookEvent{}, fmt.Errorf("%w: %v", ErrInvalidWebhookSignature, err)
	}

	var peek struct {
		EventType string `json:"eventType"`
	}
	if err := json.Unmarshal(rawBody, &peek); err != nil {
		return WebhookEvent{}, fmt.Errorf("%w: %v", ErrInvalidWebhookPayload, err)
	}
	if peek.EventType == "" {
		return WebhookEvent{}, fmt.Errorf("%w: missing eventType", ErrInvalidWebhookPayload)
	}

	if strings.HasPrefix(peek.EventType, "payout.") {
		evt, err := a.client.VerifyAndParsePayoutWebhook(rawBody, headers)
		if err != nil {
			return WebhookEvent{}, fmt.Errorf("%w: %v", ErrInvalidWebhookPayload, err)
		}
		return WebhookEvent{
			EventID:       evt.EventID,
			EventType:     evt.EventType,
			ResourceID:    evt.PayoutID,
			OrderID:       evt.ReferenceID,
			AmountMinor:   evt.Amount.AmountMinor,
			Currency:      evt.Amount.Currency,
			FailureCode:   derefString(evt.FailureCode),
			FailureReason: derefString(evt.FailureReason),
		}, nil
	}

	evt, err := a.client.VerifyAndParseWebhook(rawBody, headers)
	if err != nil {
		return WebhookEvent{}, fmt.Errorf("%w: %v", ErrInvalidWebhookPayload, err)
	}
	return WebhookEvent{
		EventID:       evt.EventID,
		EventType:     evt.EventType,
		ResourceID:    evt.SessionID,
		OrderID:       evt.OrderID,
		AmountMinor:   evt.Amount.AmountMinor,
		Currency:      evt.Amount.Currency,
		FailureCode:   derefString(evt.FailureCode),
		FailureReason: derefString(evt.FailureReason),
	}, nil
}

func toMockFault(fc *FaultConfig) *mockpay.FaultConfig {
	if fc == nil {
		return nil
	}
	return &mockpay.FaultConfig{
		AutoOutcome:            fc.AutoOutcome,
		AutoOutcomeDelayMs:     fc.AutoOutcomeDelayMs,
		WebhookDelayMs:         fc.WebhookDelayMs,
		CorruptSignature:       fc.CorruptSignature,
		DuplicateDeliveryCount: fc.DuplicateDeliveryCount,
	}
}

func lookupHeader(headers map[string]string, target string) string {
	for k, v := range headers {
		if strings.EqualFold(k, target) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
