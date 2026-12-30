package wallet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/payment"
	"github.com/brionac626/bustabit-backend/internal/realtime"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

const (
	MinAmountMinor = int64(100)         // $1.00
	MaxAmountMinor = int64(100_000_000) // $1,000,000.00
)

var (
	ErrProviderUnavailable = errors.New("payment provider unavailable")
	ErrInvalidRequest      = errors.New("invalid wallet request")
)

// Store abstracts SQLite wallet, webhook deduplication, and ledger persistence.
type Store interface {
	CreateDepositTx(ctx context.Context, tx domain.WalletTx) (stored domain.WalletTx, reused bool, err error)
	CreateWithdrawalTx(ctx context.Context, tx domain.WalletTx) (stored domain.WalletTx, balanceAfter int64, reused bool, err error)
	SetWalletTxProviderRef(ctx context.Context, txID, providerRefID, checkoutURL string) (domain.WalletTx, error)
	FailDepositTx(ctx context.Context, txID, failureCode, failureReason string) (domain.WalletTx, error)
	FailAndRefundWithdrawalTx(ctx context.Context, txID, failureCode, failureReason string) (updated domain.WalletTx, balanceAfter int64, refunded bool, err error)
	ListWalletTxs(ctx context.Context, userID string, limit int) ([]domain.WalletTx, error)
	ProcessWebhookEventTx(ctx context.Context, evt payment.WebhookEvent, rawPayload string) (sqlite.WebhookProcessResult, error)
	ListEntries(ctx context.Context, userID string, limit int) ([]ledger.Entry, error)
	GetBalance(ctx context.Context, userID string) (int64, error)
}

// Config configures wallet callback URLs and logging.
type Config struct {
	WebhookURL string
	ReturnURL  string
	Logger     *slog.Logger
}

// CreateDepositInput specifies deposit creation parameters.
type CreateDepositInput struct {
	AmountMinor    int64
	Currency       string
	SimulateMode   string
	IdempotencyKey string
	Fault          *payment.FaultConfig
}

// CreateWithdrawalInput specifies withdrawal creation parameters.
type CreateWithdrawalInput struct {
	AmountMinor    int64
	Currency       string
	Destination    string
	IdempotencyKey string
	Fault          *payment.FaultConfig
}

// Service orchestrates deposits, withdrawals (freeze + refund safety), webhooks, and ledger queries.
type Service struct {
	store    Store
	provider payment.PaymentProvider
	bus      realtime.EventBus
	cfg      Config
	log      *slog.Logger
}

// New constructs a wallet Service.
func New(store Store, provider payment.PaymentProvider, bus realtime.EventBus, cfg Config) *Service {
	if bus == nil {
		bus = realtime.NopEventBus{}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:    store,
		provider: provider,
		bus:      bus,
		cfg:      cfg,
		log:      logger,
	}
}

// CreateDeposit creates a deposit record, initiates a payment-mock-service session, and optionally triggers simulation.
func (s *Service) CreateDeposit(ctx context.Context, userID string, input CreateDepositInput) (domain.WalletTx, error) {
	if input.AmountMinor < MinAmountMinor || input.AmountMinor > MaxAmountMinor {
		return domain.WalletTx{}, fmt.Errorf("%w: amountMinor must be between %d and %d", domain.ErrInvalidAmount, MinAmountMinor, MaxAmountMinor)
	}
	currency := strings.ToUpper(strings.TrimSpace(input.Currency))
	if currency == "" {
		currency = domain.CurrencyUSD
	}
	if len(currency) != 3 {
		return domain.WalletTx{}, fmt.Errorf("%w: currency must be a 3-letter ISO code", ErrInvalidRequest)
	}
	mode := strings.ToLower(strings.TrimSpace(input.SimulateMode))
	if mode == "" {
		mode = "checkout"
	}
	switch mode {
	case "checkout", "instant_success", "delayed_success", "instant_fail":
	default:
		return domain.WalletTx{}, fmt.Errorf("%w: simulateMode %q", domain.ErrInvalidMode, input.SimulateMode)
	}
	if err := validateFault(input.Fault, false); err != nil {
		return domain.WalletTx{}, err
	}

	txID := "dep_" + uuid.NewString()
	orderNumber := "DEP-" + strings.ToUpper(txID[4:12])
	idemKey := strings.TrimSpace(input.IdempotencyKey)

	stored, reused, err := s.store.CreateDepositTx(ctx, domain.WalletTx{
		TxID:           txID,
		UserID:         userID,
		Direction:      domain.WalletDirectionDeposit,
		Status:         domain.WalletTxPending,
		AmountMinor:    input.AmountMinor,
		Currency:       currency,
		IdempotencyKey: idemKey,
		CreatedAt:      time.Now().UTC(),
	})
	if err != nil {
		return domain.WalletTx{}, err
	}
	if reused {
		return stored, nil
	}

	var providerFault *payment.FaultConfig
	if input.Fault != nil {
		cp := *input.Fault
		providerFault = &cp
	}
	switch mode {
	case "delayed_success":
		if providerFault == nil {
			providerFault = &payment.FaultConfig{}
		}
		providerFault.AutoOutcome = "succeed"
		if providerFault.WebhookDelayMs >= 1000 && providerFault.AutoOutcomeDelayMs == 0 {
			providerFault.AutoOutcomeDelayMs = 150
		} else if providerFault.AutoOutcomeDelayMs < 2500 {
			providerFault.AutoOutcomeDelayMs = 2500
		}
	case "instant_success", "instant_fail":
		// Triggered explicitly via SimulateDeposit after persisting provider_ref_id.
		if providerFault != nil {
			providerFault.AutoOutcome = ""
			providerFault.AutoOutcomeDelayMs = 0
		}
	}

	depRes, err := s.provider.CreateDeposit(ctx, payment.DepositRequest{
		TxID:           stored.TxID,
		UserID:         userID,
		OrderNumber:    orderNumber,
		AmountMinor:    stored.AmountMinor,
		Currency:       stored.Currency,
		IdempotencyKey: firstNonEmpty(idemKey, stored.TxID),
		ReturnURL:      s.cfg.ReturnURL,
		WebhookURL:     s.cfg.WebhookURL,
		Fault:          providerFault,
	})
	if err != nil {
		if _, failErr := s.store.FailDepositTx(ctx, stored.TxID, "provider_error", err.Error()); failErr != nil {
			s.log.Warn("failed to mark deposit failed after provider error", "tx_id", stored.TxID, "error", failErr)
		}
		return domain.WalletTx{}, fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
	}

	updated, err := s.store.SetWalletTxProviderRef(ctx, stored.TxID, depRes.SessionID, depRes.CheckoutURL)
	if err != nil {
		return domain.WalletTx{}, err
	}

	if mode == "instant_success" || mode == "instant_fail" {
		simReq := payment.SimulateDepositRequest{}
		if input.Fault != nil {
			simReq.DelayMs = input.Fault.WebhookDelayMs
			simReq.CorruptSignature = input.Fault.CorruptSignature
			simReq.DuplicateDeliveryCount = input.Fault.DuplicateDeliveryCount
		}
		if mode == "instant_success" {
			simReq.Action = "succeed"
		} else {
			simReq.Action = "fail_custom"
			simReq.FailureCode = "card_declined"
			simReq.FailureReason = "Simulated deposit decline"
		}
		if err := s.provider.SimulateDeposit(ctx, depRes.SessionID, simReq); err != nil {
			return domain.WalletTx{}, fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
		}
	}

	return updated, nil
}

// CreateWithdrawal freezes funds atomically via WITHDRAW_LOCK, then calls payment-mock-service Payout API.
// If the upstream provider call fails synchronously, it atomically refunds the locked funds.
func (s *Service) CreateWithdrawal(ctx context.Context, userID string, input CreateWithdrawalInput) (domain.WalletTx, error) {
	if input.AmountMinor < MinAmountMinor || input.AmountMinor > MaxAmountMinor {
		return domain.WalletTx{}, fmt.Errorf("%w: amountMinor must be between %d and %d", domain.ErrInvalidAmount, MinAmountMinor, MaxAmountMinor)
	}
	currency := strings.ToUpper(strings.TrimSpace(input.Currency))
	if currency == "" {
		currency = domain.CurrencyUSD
	}
	if len(currency) != 3 {
		return domain.WalletTx{}, fmt.Errorf("%w: currency must be a 3-letter ISO code", ErrInvalidRequest)
	}
	dest := strings.TrimSpace(input.Destination)
	if len(dest) < 3 || len(dest) > 120 {
		return domain.WalletTx{}, domain.ErrInvalidDestination
	}
	if err := validateFault(input.Fault, true); err != nil {
		return domain.WalletTx{}, err
	}

	txID := "wd_" + uuid.NewString()
	orderNumber := "WD-" + strings.ToUpper(txID[3:11])
	idemKey := strings.TrimSpace(input.IdempotencyKey)

	stored, balAfter, reused, err := s.store.CreateWithdrawalTx(ctx, domain.WalletTx{
		TxID:           txID,
		UserID:         userID,
		Direction:      domain.WalletDirectionWithdraw,
		Status:         domain.WalletTxPending,
		AmountMinor:    input.AmountMinor,
		Currency:       currency,
		Destination:    dest,
		IdempotencyKey: idemKey,
		CreatedAt:      time.Now().UTC(),
	})
	if err != nil {
		return domain.WalletTx{}, err
	}
	if reused {
		return stored, nil
	}

	s.emitBalanceUpdated(ctx, userID, balAfter, stored.Currency, "WITHDRAW_LOCK", stored.TxID)

	var providerFault *payment.FaultConfig
	if input.Fault != nil {
		cp := *input.Fault
		if cp.AutoOutcome != "" && cp.AutoOutcomeDelayMs == 0 {
			cp.AutoOutcomeDelayMs = 250
		}
		providerFault = &cp
	}

	poRes, err := s.provider.CreatePayout(ctx, payment.PayoutRequest{
		TxID:           stored.TxID,
		UserID:         userID,
		OrderNumber:    orderNumber,
		AmountMinor:    stored.AmountMinor,
		Currency:       stored.Currency,
		Destination:    dest,
		IdempotencyKey: firstNonEmpty(idemKey, stored.TxID),
		WebhookURL:     s.cfg.WebhookURL,
		Fault:          providerFault,
	})
	if err != nil {
		_, refundBal, refunded, refundErr := s.store.FailAndRefundWithdrawalTx(ctx, stored.TxID, "provider_error", err.Error())
		if refundErr != nil {
			s.log.Error("failed to refund withdrawal after provider error", "tx_id", stored.TxID, "error", refundErr)
		} else if refunded {
			s.emitBalanceUpdated(ctx, userID, refundBal, stored.Currency, "WITHDRAW_REFUND", stored.TxID)
		}
		return domain.WalletTx{}, fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
	}

	updated, err := s.store.SetWalletTxProviderRef(ctx, stored.TxID, poRes.PayoutID, "")
	if err != nil {
		return domain.WalletTx{}, err
	}
	return updated, nil
}

// HandleWebhook verifies HMAC-SHA256 signatures, deduplicates events, updates wallet/ledger atomically,
// and notifies connected WebSocket sessions.
func (s *Service) HandleWebhook(ctx context.Context, rawBody []byte, headers map[string]string) (sqlite.WebhookProcessResult, error) {
	evt, err := s.provider.VerifyWebhook(rawBody, headers)
	if err != nil {
		return sqlite.WebhookProcessResult{}, err
	}
	res, err := s.store.ProcessWebhookEventTx(ctx, evt, string(rawBody))
	if err != nil {
		return sqlite.WebhookProcessResult{}, err
	}
	if !res.AlreadyProcessed && !res.Ignored && res.NotifyReason != "" {
		s.emitBalanceUpdated(ctx, res.Tx.UserID, res.BalanceAfterMinor, res.Tx.Currency, res.NotifyReason, res.Tx.TxID)
	}
	return res, nil
}

// ListTransactions returns recent deposit and withdrawal records for a user.
func (s *Service) ListTransactions(ctx context.Context, userID string, limit int) ([]domain.WalletTx, error) {
	return s.store.ListWalletTxs(ctx, userID, limit)
}

// ListLedger returns immutable ledger entries for a user.
func (s *Service) ListLedger(ctx context.Context, userID string, limit int) ([]ledger.Entry, error) {
	return s.store.ListEntries(ctx, userID, limit)
}

func (s *Service) emitBalanceUpdated(ctx context.Context, userID string, balanceMinor int64, currency, reason, txID string) {
	if err := s.bus.SendToUser(ctx, userID, realtime.Event{
		Type: "wallet:balance_updated",
		Payload: map[string]any{
			"balanceMinor": balanceMinor,
			"currency":     currency,
			"reason":       reason,
			"txId":         txID,
		},
	}); err != nil {
		s.log.Warn("wallet balance notification failed", "user_id", userID, "tx_id", txID, "error", err)
	}
}

func validateFault(fc *payment.FaultConfig, allowAutoOutcome bool) error {
	if fc == nil {
		return nil
	}
	if fc.WebhookDelayMs < 0 || fc.AutoOutcomeDelayMs < 0 {
		return fmt.Errorf("%w: fault delays must be non-negative", domain.ErrInvalidMode)
	}
	if fc.DuplicateDeliveryCount < 0 || fc.DuplicateDeliveryCount > 5 {
		return fmt.Errorf("%w: duplicateDeliveryCount must be between 1 and 5", domain.ErrInvalidMode)
	}
	if allowAutoOutcome {
		switch strings.ToLower(strings.TrimSpace(fc.AutoOutcome)) {
		case "", "succeeded", "failed", "processing":
		default:
			return fmt.Errorf("%w: autoOutcome %q", domain.ErrInvalidMode, fc.AutoOutcome)
		}
	}
	return nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
