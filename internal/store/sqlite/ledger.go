package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
)

// GetBalance returns the user's current integer balance in minor units.
func (s *Store) GetBalance(ctx context.Context, userID string) (int64, error) {
	var balance int64
	err := s.db.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, userID).Scan(&balance)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ledger.ErrUserNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("query balance: %w", err)
	}
	return balance, nil
}

// ApplyEntry atomically updates user balance and appends an immutable ledger entry.
func (s *Store) ApplyEntry(ctx context.Context, entry ledger.Entry) (int64, error) {
	var balanceAfter int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var applyErr error
		balanceAfter, applyErr = applyEntryTx(ctx, tx, entry)
		return applyErr
	})
	return balanceAfter, err
}

func applyEntryTx(ctx context.Context, tx *sql.Tx, entry ledger.Entry) (int64, error) {
	if strings.TrimSpace(entry.UserID) == "" || entry.Kind == "" || entry.DeltaMinor == 0 {
		return 0, ledger.ErrInvalidEntry
	}
	currency := strings.ToUpper(strings.TrimSpace(entry.Currency))
	if currency == "" {
		currency = domain.CurrencyUSD
	}
	if len(currency) != 3 {
		return 0, ledger.ErrInvalidEntry
	}

	if entry.RefID != "" {
		var existingBalance int64
		err := tx.QueryRowContext(ctx,
			`SELECT balance_after_minor FROM ledger_entries WHERE user_id = ? AND kind = ? AND ref_id = ?`,
			entry.UserID, string(entry.Kind), entry.RefID,
		).Scan(&existingBalance)
		if err == nil {
			return existingBalance, ledger.ErrDuplicateEntry
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("check duplicate ledger entry: %w", err)
		}
	}

	var current int64
	err := tx.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, entry.UserID).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ledger.ErrUserNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("query balance in tx: %w", err)
	}

	if entry.DeltaMinor > 0 && current > math.MaxInt64-entry.DeltaMinor {
		return 0, fmt.Errorf("%w: balance overflow", ledger.ErrInvalidEntry)
	}
	if entry.DeltaMinor < 0 && current < -entry.DeltaMinor {
		return 0, ledger.ErrInsufficientBalance
	}
	nextBalance := current + entry.DeltaMinor

	now := entry.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowStr := formatTime(now)

	id := entry.ID
	if id == "" {
		id = "le_" + uuid.NewString()
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE users SET balance_minor = ?, updated_at = ? WHERE id = ?`,
		nextBalance, nowStr, entry.UserID,
	); err != nil {
		return 0, fmt.Errorf("update user balance: %w", err)
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO ledger_entries (id, user_id, kind, delta_minor, balance_after_minor, currency, ref_id, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		id, entry.UserID, string(entry.Kind), entry.DeltaMinor, nextBalance, currency, entry.RefID, nowStr,
	); err != nil {
		if isUniqueConstraintErr(err) {
			return 0, ledger.ErrDuplicateEntry
		}
		return 0, fmt.Errorf("insert ledger entry: %w", err)
	}

	return nextBalance, nil
}

// ListEntries returns up to limit most recent ledger entries for a user.
func (s *Store) ListEntries(ctx context.Context, userID string, limit int) ([]ledger.Entry, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, user_id, kind, delta_minor, balance_after_minor, currency, ref_id, created_at
		 FROM ledger_entries
		 WHERE user_id = ?
		 ORDER BY created_at DESC, rowid DESC
		 LIMIT ?`,
		userID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list ledger entries: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []ledger.Entry
	for rows.Next() {
		var e ledger.Entry
		var kindStr, createdAtStr string
		if err := rows.Scan(&e.ID, &e.UserID, &kindStr, &e.DeltaMinor, &e.BalanceAfterMinor, &e.Currency, &e.RefID, &createdAtStr); err != nil {
			return nil, fmt.Errorf("scan ledger entry: %w", err)
		}
		e.Kind = ledger.EntryKind(kindStr)
		t, err := parseTime(createdAtStr)
		if err != nil {
			return nil, fmt.Errorf("parse ledger created_at: %w", err)
		}
		e.CreatedAt = t
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate ledger entries: %w", err)
	}
	return out, nil
}

// ReconcileUserBalance verifies that users.balance_minor equals SUM(ledger_entries.delta_minor).
func (s *Store) ReconcileUserBalance(ctx context.Context, userID string) (balanceMinor, ledgerSumMinor int64, ok bool, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, userID).Scan(&balanceMinor)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, ledger.ErrUserNotFound
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("query balance for reconcile: %w", err)
	}
	if err = s.db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(delta_minor), 0) FROM ledger_entries WHERE user_id = ?`,
		userID,
	).Scan(&ledgerSumMinor); err != nil {
		return 0, 0, false, fmt.Errorf("sum ledger entries: %w", err)
	}
	return balanceMinor, ledgerSumMinor, balanceMinor == ledgerSumMinor, nil
}
