package payment

import (
	"errors"
	"testing"
	"time"

	"github.com/brionac626/payment-mock-service/pkg/mockpay"
)

func TestMockPayAdapterVerifyWebhook(t *testing.T) {
	const secret = "test-webhook-secret"
	fixedNow := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	adapter := NewMockPayAdapter(MockPayConfig{
		BaseURL:       "http://localhost:8081",
		APIKey:        "test-api-key",
		WebhookSecret: secret,
		MaxSkew:       5 * time.Minute,
		Clock:         func() time.Time { return fixedNow },
	})

	t.Run("valid payment.succeeded webhook", func(t *testing.T) {
		raw := []byte(`{"eventId":"evt_pay_1","eventType":"payment.succeeded","sessionId":"sess_123","orderId":"dep_abc","amount":{"amountMinor":5000,"currency":"USD"},"occurredAt":"2026-12-30T12:00:00Z"}`)
		sig := mockpay.SignPayload(secret, fixedNow, raw)
		evt, err := adapter.VerifyWebhook(raw, map[string]string{
			"x-payment-event-id":  "evt_pay_1",
			"x-payment-signature": sig,
		})
		if err != nil {
			t.Fatalf("expected valid webhook, got err: %v", err)
		}
		if evt.EventID != "evt_pay_1" || evt.EventType != "payment.succeeded" || evt.ResourceID != "sess_123" || evt.OrderID != "dep_abc" || evt.AmountMinor != 5000 || evt.Currency != "USD" {
			t.Fatalf("unexpected parsed event: %+v", evt)
		}
	})

	t.Run("valid payout.failed webhook", func(t *testing.T) {
		raw := []byte(`{"eventId":"evt_po_1","eventType":"payout.failed","payoutId":"po_456","referenceId":"wd_xyz","amount":{"amountMinor":2500,"currency":"USD"},"destination":{"type":"bank_account","label":"Demo Bank ****1234"},"failureCode":"bank_rejected","failureReason":"account closed","occurredAt":"2026-12-30T12:00:00Z"}`)
		sig := mockpay.SignPayload(secret, fixedNow, raw)
		evt, err := adapter.VerifyWebhook(raw, map[string]string{
			mockpay.HeaderEventID:   "evt_po_1",
			mockpay.HeaderSignature: sig,
		})
		if err != nil {
			t.Fatalf("expected valid payout webhook, got err: %v", err)
		}
		if evt.EventID != "evt_po_1" || evt.EventType != "payout.failed" || evt.ResourceID != "po_456" || evt.OrderID != "wd_xyz" || evt.FailureCode != "bank_rejected" || evt.FailureReason != "account closed" {
			t.Fatalf("unexpected parsed payout event: %+v", evt)
		}
	})

	t.Run("corrupt signature returns ErrInvalidWebhookSignature", func(t *testing.T) {
		raw := []byte(`{"eventId":"evt_bad","eventType":"payment.succeeded","sessionId":"sess_1","orderId":"dep_1","amount":{"amountMinor":100,"currency":"USD"}}`)
		sig := mockpay.SignPayload("wrong-secret", fixedNow, raw)
		_, err := adapter.VerifyWebhook(raw, map[string]string{
			mockpay.HeaderEventID:   "evt_bad",
			mockpay.HeaderSignature: sig,
		})
		if !errors.Is(err, ErrInvalidWebhookSignature) {
			t.Fatalf("expected ErrInvalidWebhookSignature, got: %v", err)
		}
	})

	t.Run("stale timestamp outside skew returns ErrInvalidWebhookSignature", func(t *testing.T) {
		raw := []byte(`{"eventId":"evt_old","eventType":"payment.succeeded","sessionId":"sess_1","orderId":"dep_1","amount":{"amountMinor":100,"currency":"USD"}}`)
		sig := mockpay.SignPayload(secret, fixedNow.Add(-6*time.Minute), raw)
		_, err := adapter.VerifyWebhook(raw, map[string]string{
			mockpay.HeaderEventID:   "evt_old",
			mockpay.HeaderSignature: sig,
		})
		if !errors.Is(err, ErrInvalidWebhookSignature) {
			t.Fatalf("expected ErrInvalidWebhookSignature for stale ts, got: %v", err)
		}
	})

	t.Run("missing event id returns ErrInvalidWebhookSignature", func(t *testing.T) {
		raw := []byte(`{"eventId":"evt_1","eventType":"payment.succeeded"}`)
		sig := mockpay.SignPayload(secret, fixedNow, raw)
		_, err := adapter.VerifyWebhook(raw, map[string]string{
			mockpay.HeaderSignature: sig,
		})
		if !errors.Is(err, ErrInvalidWebhookSignature) {
			t.Fatalf("expected ErrInvalidWebhookSignature for missing event id, got: %v", err)
		}
	})
}
