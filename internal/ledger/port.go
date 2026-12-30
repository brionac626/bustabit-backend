package ledger

import (
	"context"
	"errors"
	"time"
)

// Sentinel errors returned by LedgerRepository implementations.
var (
	ErrInsufficientBalance = errors.New("insufficient balance")
	ErrUserNotFound        = errors.New("user not found")
	ErrInvalidEntry        = errors.New("invalid ledger entry")
	ErrDuplicateEntry      = errors.New("duplicate ledger entry")
)

// EntryKind classifies immutable ledger movements.
type EntryKind string

const (
	EntryDeposit         EntryKind = "DEPOSIT"
	EntryWithdrawLock    EntryKind = "WITHDRAW_LOCK"
	EntryWithdrawRefund  EntryKind = "WITHDRAW_REFUND"
	EntryBetWager        EntryKind = "BET_WAGER"
	EntryBetWin          EntryKind = "BET_WIN"
	EntryBetCancelRefund EntryKind = "BET_CANCEL_REFUND"
)

// Entry represents an immutable ledger record.
type Entry struct {
	ID                string
	UserID            string
	Kind              EntryKind
	DeltaMinor        int64
	BalanceAfterMinor int64
	Currency          string
	RefID             string
	CreatedAt         time.Time
}

// LedgerRepository abstracts atomic balance updates and audit trails.
// MVP implementation: SQLite WAL (M1). Production implementation: PostgreSQL Double-Entry Ledger.
type LedgerRepository interface {
	GetBalance(ctx context.Context, userID string) (int64, error)
	ApplyEntry(ctx context.Context, entry Entry) (balanceAfterMinor int64, err error)
	ListEntries(ctx context.Context, userID string, limit int) ([]Entry, error)
}
