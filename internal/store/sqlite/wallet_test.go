package sqlite

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/payment"
)

func TestWalletAndWebhookAtomicFlow(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	user := domain.User{
		ID:       "usr_wallet_1",
		Username: "WalletTester",
		IsGuest:  true,
		Currency: domain.CurrencyUSD,
	}
	if _, err := store.CreateUserWithToken(ctx, user, "", 10000); err != nil {
		t.Fatalf("create user: %v", err)
	}

	// Deposit idempotency.
	dep := domain.WalletTx{
		TxID:           "dep_1",
		UserID:         user.ID,
		AmountMinor:    5000,
		Currency:       domain.CurrencyUSD,
		IdempotencyKey: "idem-dep-1",
		CreatedAt:      time.Now().UTC(),
	}
	storedDep, reused, err := store.CreateDepositTx(ctx, dep)
	if err != nil || reused || storedDep.Status != domain.WalletTxPending {
		t.Fatalf("CreateDepositTx failed: tx=%+v reused=%v err=%v", storedDep, reused, err)
	}
	reusedDep, reused, err := store.CreateDepositTx(ctx, domain.WalletTx{
		TxID:           "dep_1_dup",
		UserID:         user.ID,
		AmountMinor:    5000,
		Currency:       domain.CurrencyUSD,
		IdempotencyKey: "idem-dep-1",
	})
	if err != nil || !reused || reusedDep.TxID != "dep_1" {
		t.Fatalf("expected reused deposit dep_1, got tx=%+v reused=%v err=%v", reusedDep, reused, err)
	}

	// Cross-direction idempotency key conflict.
	if _, _, _, err := store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           "wd_conflict",
		UserID:         user.ID,
		AmountMinor:    1000,
		Currency:       domain.CurrencyUSD,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "idem-dep-1",
	}); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// Deposit webhook credit + duplicate event_id + distinct event_id after terminal state.
	depRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:     "evt_dep_ok_1",
		EventType:   "payment.succeeded",
		ResourceID:  "sess_1",
		OrderID:     "dep_1",
		AmountMinor: 5000,
		Currency:    domain.CurrencyUSD,
	}, `{"eventId":"evt_dep_ok_1"}`)
	if err != nil || !depRes.BalanceChanged || depRes.BalanceAfterMinor != 15000 || depRes.Tx.Status != domain.WalletTxSucceeded {
		t.Fatalf("unexpected deposit webhook result: %+v err=%v", depRes, err)
	}

	dupRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:     "evt_dep_ok_1",
		EventType:   "payment.succeeded",
		ResourceID:  "sess_1",
		OrderID:     "dep_1",
		AmountMinor: 5000,
		Currency:    domain.CurrencyUSD,
	}, `{"eventId":"evt_dep_ok_1"}`)
	if err != nil || !dupRes.AlreadyProcessed || dupRes.BalanceChanged {
		t.Fatalf("expected duplicate webhook no-op, got %+v err=%v", dupRes, err)
	}

	lateRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:     "evt_dep_late_2",
		EventType:   "payment.failed",
		ResourceID:  "sess_1",
		OrderID:     "dep_1",
		AmountMinor: 5000,
		Currency:    domain.CurrencyUSD,
	}, `{"eventId":"evt_dep_late_2"}`)
	if err != nil || !lateRes.Ignored || lateRes.BalanceChanged {
		t.Fatalf("expected terminal-state event ignored, got %+v err=%v", lateRes, err)
	}

	// Withdrawal exceeding balance rolls back cleanly.
	if _, _, _, err := store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           "wd_too_big",
		UserID:         user.ID,
		AmountMinor:    99999,
		Currency:       domain.CurrencyUSD,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "idem-wd-big",
	}); !errors.Is(err, ledger.ErrInsufficientBalance) {
		t.Fatalf("expected ErrInsufficientBalance, got %v", err)
	}

	// Withdrawal freeze -> processing -> failed payout auto-refund -> duplicate ignored.
	wd1, bal, reused, err := store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           "wd_1",
		UserID:         user.ID,
		AmountMinor:    4000,
		Currency:       domain.CurrencyUSD,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "idem-wd-1",
	})
	if err != nil || reused || bal != 11000 || wd1.Status != domain.WalletTxPending {
		t.Fatalf("withdrawal freeze failed: wd=%+v bal=%d reused=%v err=%v", wd1, bal, reused, err)
	}

	procRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:     "evt_wd_proc",
		EventType:   "payout.processing",
		ResourceID:  "po_1",
		OrderID:     "wd_1",
		AmountMinor: 4000,
		Currency:    domain.CurrencyUSD,
	}, `{"eventId":"evt_wd_proc"}`)
	if err != nil || procRes.Tx.Status != domain.WalletTxProcessing || procRes.BalanceChanged {
		t.Fatalf("unexpected payout.processing result: %+v err=%v", procRes, err)
	}

	failRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:       "evt_wd_fail",
		EventType:     "payout.failed",
		ResourceID:    "po_1",
		OrderID:       "wd_1",
		AmountMinor:   4000,
		Currency:      domain.CurrencyUSD,
		FailureCode:   "bank_rejected",
		FailureReason: "account closed",
	}, `{"eventId":"evt_wd_fail"}`)
	if err != nil || !failRes.BalanceChanged || failRes.BalanceAfterMinor != 15000 || failRes.Tx.Status != domain.WalletTxFailed {
		t.Fatalf("unexpected payout.failed refund result: %+v err=%v", failRes, err)
	}

	// Synchronous provider-error rollback test.
	_, bal2, _, err := store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           "wd_sync_fail",
		UserID:         user.ID,
		AmountMinor:    3000,
		Currency:       domain.CurrencyUSD,
		Destination:    "Demo Bank ****5678",
		IdempotencyKey: "idem-wd-sync",
	})
	if err != nil || bal2 != 12000 {
		t.Fatalf("wd_sync_fail freeze failed: bal=%d err=%v", bal2, err)
	}
	syncTx, refundBal, refunded, err := store.FailAndRefundWithdrawalTx(ctx, "wd_sync_fail", "provider_error", "timeout")
	if err != nil || !refunded || refundBal != 15000 || syncTx.Status != domain.WalletTxFailed {
		t.Fatalf("FailAndRefundWithdrawalTx failed: tx=%+v bal=%d refunded=%v err=%v", syncTx, refundBal, refunded, err)
	}

	// Final successful withdrawal.
	if _, bal3, _, err := store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           "wd_ok",
		UserID:         user.ID,
		AmountMinor:    2000,
		Currency:       domain.CurrencyUSD,
		Destination:    "Demo Bank ****1234",
		IdempotencyKey: "idem-wd-ok",
	}); err != nil || bal3 != 13000 {
		t.Fatalf("wd_ok freeze failed: bal=%d err=%v", bal3, err)
	}
	okRes, err := store.ProcessWebhookEventTx(ctx, payment.WebhookEvent{
		EventID:     "evt_wd_ok",
		EventType:   "payout.succeeded",
		ResourceID:  "po_ok",
		OrderID:     "wd_ok",
		AmountMinor: 2000,
		Currency:    domain.CurrencyUSD,
	}, `{"eventId":"evt_wd_ok"}`)
	if err != nil || okRes.BalanceChanged || okRes.BalanceAfterMinor != 13000 || okRes.Tx.Status != domain.WalletTxSucceeded {
		t.Fatalf("unexpected payout.succeeded result: %+v err=%v", okRes, err)
	}

	balFinal, sumFinal, ok, err := store.ReconcileUserBalance(ctx, user.ID)
	if err != nil || !ok || balFinal != 13000 || sumFinal != 13000 {
		t.Fatalf("ledger reconciliation mismatch: bal=%d sum=%d ok=%v err=%v", balFinal, sumFinal, ok, err)
	}
}
