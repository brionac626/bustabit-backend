package payment

import "context"

// FaultConfig mirrors optional fault injection parameters forwarded to payment-mock-service.
type FaultConfig struct {
	AutoOutcome            string
	AutoOutcomeDelayMs     int
	WebhookDelayMs         int
	CorruptSignature       bool
	DuplicateDeliveryCount int
}

// DepositRequest describes a pay-in session request.
type DepositRequest struct {
	TxID           string
	UserID         string
	OrderNumber    string
	AmountMinor    int64
	Currency       string
	IdempotencyKey string
	ReturnURL      string
	WebhookURL     string
	Fault          *FaultConfig
}

// DepositResult contains the provider reference and optional checkout URL.
type DepositResult struct {
	SessionID   string
	Status      string
	CheckoutURL string
}

// PayoutRequest describes a Strategy B outbound withdrawal request (payment-mock-service M0.5).
type PayoutRequest struct {
	TxID           string
	UserID         string
	OrderNumber    string
	AmountMinor    int64
	Currency       string
	Destination    string
	IdempotencyKey string
	WebhookURL     string
	Fault          *FaultConfig
}

// PayoutResult contains the created payout reference and initial status.
type PayoutResult struct {
	PayoutID string
	Status   string
}

// WebhookEvent represents a verified inbound Pay-in or Payout webhook event.
type WebhookEvent struct {
	EventID       string
	EventType     string
	ResourceID    string
	OrderID       string
	AmountMinor   int64
	Currency      string
	FailureCode   string
	FailureReason string
}

// PaymentProvider abstracts bidirectional payment rails.
// MVP implementation: MockPayServiceAdapter using pkg/mockpay (M3).
// Production implementation: Live PSP or hot/cold crypto wallet gateway.
type PaymentProvider interface {
	CreateDeposit(ctx context.Context, req DepositRequest) (DepositResult, error)
	CreatePayout(ctx context.Context, req PayoutRequest) (PayoutResult, error)
	VerifyWebhook(rawBody []byte, headers map[string]string) (WebhookEvent, error)
}
