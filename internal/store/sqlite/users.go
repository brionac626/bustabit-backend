package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
)

// CreateUser inserts a user with initial balance_minor = 0.
// Call ApplyEntry with EntryDeposit to credit funds so ledger reconciliation always holds.
func (s *Store) CreateUser(ctx context.Context, user domain.User) error {
	now := user.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	updated := user.UpdatedAt.UTC()
	if updated.IsZero() {
		updated = now
	}
	currency := strings.ToUpper(strings.TrimSpace(user.Currency))
	if currency == "" {
		currency = domain.CurrencyUSD
	}

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO users (id, username, is_guest, is_bot, balance_minor, currency, created_at, updated_at)
		 VALUES (?, ?, ?, ?, 0, ?, ?, ?)`,
		user.ID, user.Username, boolToInt(user.IsGuest), boolToInt(user.IsBot), currency, formatTime(now), formatTime(updated),
	)
	if err != nil {
		return fmt.Errorf("create user: %w", err)
	}
	return nil
}

// GetUser retrieves a user by ID.
func (s *Store) GetUser(ctx context.Context, userID string) (domain.User, error) {
	var u domain.User
	var isGuest, isBot int
	var createdStr, updatedStr string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, is_guest, is_bot, balance_minor, currency, created_at, updated_at
		 FROM users WHERE id = ?`,
		userID,
	).Scan(&u.ID, &u.Username, &isGuest, &isBot, &u.BalanceMinor, &u.Currency, &createdStr, &updatedStr)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.User{}, ErrNotFound
	}
	if err != nil {
		return domain.User{}, fmt.Errorf("get user: %w", err)
	}
	u.IsGuest = isGuest == 1
	u.IsBot = isBot == 1
	u.CreatedAt, err = parseTime(createdStr)
	if err != nil {
		return domain.User{}, fmt.Errorf("parse user created_at: %w", err)
	}
	u.UpdatedAt, err = parseTime(updatedStr)
	if err != nil {
		return domain.User{}, fmt.Errorf("parse user updated_at: %w", err)
	}
	return u, nil
}
