package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
)

// ErrUsernameTaken is returned when creating a user with a username that already exists.
var ErrUsernameTaken = errors.New("username already taken")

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
		if isUniqueConstraintErr(err) {
			return ErrUsernameTaken
		}
		return fmt.Errorf("create user: %w", err)
	}
	return nil
}

// CreateUserWithToken atomically creates a user with auth_token_hash and optional welcome credit via ledger.
func (s *Store) CreateUserWithToken(ctx context.Context, user domain.User, tokenHash string, welcomeCreditMinor int64) (domain.User, error) {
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
	var nullToken sql.NullString
	if strings.TrimSpace(tokenHash) != "" {
		nullToken = sql.NullString{String: strings.TrimSpace(tokenHash), Valid: true}
	}

	created := user
	created.Currency = currency
	created.BalanceMinor = 0
	created.CreatedAt = now
	created.UpdatedAt = updated

	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO users (id, username, is_guest, is_bot, auth_token_hash, balance_minor, currency, created_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?)`,
			created.ID, created.Username, boolToInt(created.IsGuest), boolToInt(created.IsBot),
			nullToken, currency, formatTime(now), formatTime(updated),
		); err != nil {
			if isUniqueConstraintErr(err) {
				return ErrUsernameTaken
			}
			return fmt.Errorf("insert user with token: %w", err)
		}

		if welcomeCreditMinor > 0 {
			bal, err := applyEntryTx(ctx, tx, ledger.Entry{
				UserID:     created.ID,
				Kind:       ledger.EntryDeposit,
				DeltaMinor: welcomeCreditMinor,
				Currency:   currency,
				RefID:      "welcome_" + created.ID,
				CreatedAt:  now,
			})
			if err != nil {
				return err
			}
			created.BalanceMinor = bal
		}
		return nil
	})
	if err != nil {
		return domain.User{}, err
	}
	return created, nil
}

// GetUser retrieves a user by ID.
func (s *Store) GetUser(ctx context.Context, userID string) (domain.User, error) {
	return s.queryUser(ctx, `WHERE id = ?`, userID)
}

// GetUserByUsername retrieves a user by exact username.
func (s *Store) GetUserByUsername(ctx context.Context, username string) (domain.User, error) {
	return s.queryUser(ctx, `WHERE username = ?`, username)
}

// GetUserByTokenHash retrieves a user by SHA-256 auth token hash.
func (s *Store) GetUserByTokenHash(ctx context.Context, tokenHash string) (domain.User, error) {
	return s.queryUser(ctx, `WHERE auth_token_hash = ?`, tokenHash)
}

// UpdateUserTokenHash rotates a user's stored auth_token_hash.
func (s *Store) UpdateUserTokenHash(ctx context.Context, userID, tokenHash string) error {
	nowStr := formatTime(time.Now().UTC())
	res, err := s.db.ExecContext(ctx,
		`UPDATE users SET auth_token_hash = ?, updated_at = ? WHERE id = ?`,
		tokenHash, nowStr, userID,
	)
	if err != nil {
		return fmt.Errorf("update user token hash: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) queryUser(ctx context.Context, whereClause string, arg any) (domain.User, error) {
	var u domain.User
	var isGuest, isBot int
	var createdStr, updatedStr string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, is_guest, is_bot, balance_minor, currency, created_at, updated_at
		 FROM users `+whereClause,
		arg,
	).Scan(&u.ID, &u.Username, &isGuest, &isBot, &u.BalanceMinor, &u.Currency, &createdStr, &updatedStr)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.User{}, ErrNotFound
	}
	if err != nil {
		return domain.User{}, fmt.Errorf("query user: %w", err)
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
