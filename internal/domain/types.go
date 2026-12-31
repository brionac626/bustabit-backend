package domain

import (
	"errors"
	"math"
	"time"
)

const (
	// CurrencyUSD is the canonical 3-letter ISO-4217 currency code aligned with payment-mock-service.
	CurrencyUSD = "USD"
)

// MoneyMinor represents an integer minor-unit amount (e.g., USD cents: 100 = $1.00).
type MoneyMinor int64

// MultiplierX100 represents a multiplier scaled by 100 (e.g., 100 = 1.00x, 250 = 2.50x).
type MultiplierX100 int64

// RoundState represents the authoritative lifecycle state of a crash round.
type RoundState string

const (
	RoundWaiting RoundState = "WAITING"
	RoundRunning RoundState = "RUNNING"
	RoundCrashed RoundState = "CRASHED"
)

// BetStatus represents the lifecycle state of a player bet within a round.
type BetStatus string

const (
	BetQueued    BetStatus = "QUEUED"
	BetActive    BetStatus = "ACTIVE"
	BetCashedOut BetStatus = "CASHED_OUT"
	BetBusted    BetStatus = "BUSTED"
	BetCancelled BetStatus = "CANCELLED"
)

// User represents a player or bot account in the game system.
type User struct {
	ID           string
	Username     string
	IsGuest      bool
	IsBot        bool
	BalanceMinor int64
	Currency     string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// HashChainMeta stores public commitment metadata for a precomputed reverse SHA-256 chain.
type HashChainMeta struct {
	ChainID         string
	SaltHex         string
	TerminatingHash string
	ChainLength     int
	HouseEdgePct    int64
	MaxCapX100      int64
	NextRoundID     int64
	IsActive        bool
	CreatedAt       time.Time
}

// ChainRoundSeed holds a single consumed game hash and its round metadata.
// GameHash must NEVER be exposed externally while the round is WAITING or RUNNING.
type ChainRoundSeed struct {
	ChainID          string
	RoundID          int64
	RoundIndex       int64
	GameHash         string
	PreviousGameHash string
	TerminatingHash  string
	SaltHex          string
	HouseEdgePct     int64
	MaxCapX100       int64
}

// RoundRecord persists the authoritative state and hidden outcome of a game round.
type RoundRecord struct {
	RoundID           int64
	ChainID           string
	RoundIndex        int64
	State             RoundState
	GameHash          string
	PreviousGameHash  string
	SaltHex           string
	CrashPointX100    int64
	CrashTimeMs       int64
	BettingStartsAtMs int64
	BettingEndsAtMs   int64
	StartedAtMs       *int64
	CrashedAtMs       *int64
	BetCount          int
	TotalWageredMinor int64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// BetRecord persists a player's queued, active, or settled bet.
type BetRecord struct {
	BetID           string
	RoundID         *int64
	UserID          string
	Username        string
	IsBot           bool
	AmountMinor     int64
	AutoCashoutX100 *int64
	Status          BetStatus
	CashoutX100     *int64
	PayoutMinor     int64
	ProfitMinor     int64
	IsAutoCashout   bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// WalletDirection indicates pay-in deposit or outbound withdrawal.
type WalletDirection string

const (
	WalletDirectionDeposit  WalletDirection = "DEPOSIT"
	WalletDirectionWithdraw WalletDirection = "WITHDRAW"
)

// WalletTxStatus represents the lifecycle state of a deposit or withdrawal transaction.
type WalletTxStatus string

const (
	WalletTxPending    WalletTxStatus = "PENDING"
	WalletTxProcessing WalletTxStatus = "PROCESSING"
	WalletTxSucceeded  WalletTxStatus = "SUCCEEDED"
	WalletTxFailed     WalletTxStatus = "FAILED"
	WalletTxExpired    WalletTxStatus = "EXPIRED"
)

// IsTerminal reports whether a wallet transaction status cannot transition further.
func (s WalletTxStatus) IsTerminal() bool {
	return s == WalletTxSucceeded || s == WalletTxFailed || s == WalletTxExpired
}

// WalletTx persists a deposit or withdrawal transaction linked to payment-mock-service.
type WalletTx struct {
	TxID           string
	UserID         string
	Direction      WalletDirection
	Status         WalletTxStatus
	AmountMinor    int64
	Currency       string
	IdempotencyKey string
	ProviderRefID  string
	CheckoutURL    string
	Destination    string
	FailureCode    string
	FailureReason  string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// ChatMessageKind classifies user-sent vs system-broadcast chat messages.
type ChatMessageKind string

const (
	ChatKindUser   ChatMessageKind = "user"
	ChatKindSystem ChatMessageKind = "system"
)

// ChatMessage persists a single chat room or big-win system announcement message.
type ChatMessage struct {
	ID          string
	Kind        ChatMessageKind
	UserID      string
	Username    string
	Body        string
	Meta        map[string]any
	CreatedAtMs int64
}

// BotsConfig controls runtime simulated player bots.
type BotsConfig struct {
	Enabled bool `json:"enabled"`
	Count   int  `json:"count"`
}

var (
	ErrInvalidBetAmount    = errors.New("bet amount must be greater than zero")
	ErrInvalidMultiplier   = errors.New("cashout multiplier must be at least 100 (1.00x)")
	ErrPayoutOverflow      = errors.New("payout calculation overflows int64")
	ErrNotFound            = errors.New("record not found")
	ErrChainExhausted      = errors.New("hash chain has no unused hashes remaining")
	ErrAlreadySettled      = errors.New("bet is already settled or cancelled")
	ErrBetAlreadyExists    = errors.New("bet already exists for this user")
	ErrInvalidAmount       = errors.New("amount is outside allowed bounds")
	ErrInvalidDestination  = errors.New("withdrawal destination must be 3 to 120 characters")
	ErrInvalidMode         = errors.New("unsupported simulate mode or fault option")
	ErrIdempotencyConflict = errors.New("idempotency key was already used for a different operation")
)

// CalculatePayoutMinor computes integer floor payout and profit in minor units.
// Formula: payoutMinor = (betMinor * cashoutX100) / 100; profitMinor = payoutMinor - betMinor.
func CalculatePayoutMinor(betMinor int64, cashoutX100 int64) (payoutMinor int64, profitMinor int64, err error) {
	if betMinor <= 0 {
		return 0, 0, ErrInvalidBetAmount
	}
	if cashoutX100 < 100 {
		return 0, 0, ErrInvalidMultiplier
	}
	if betMinor > math.MaxInt64/cashoutX100 {
		return 0, 0, ErrPayoutOverflow
	}
	payoutMinor = (betMinor * cashoutX100) / 100
	profitMinor = payoutMinor - betMinor
	return payoutMinor, profitMinor, nil
}
