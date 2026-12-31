package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
)

// InsertChatMessage persists a user or system chat message in SQLite.
func (s *Store) InsertChatMessage(ctx context.Context, msg domain.ChatMessage) error {
	metaJSON := "{}"
	if len(msg.Meta) > 0 {
		raw, err := json.Marshal(msg.Meta)
		if err != nil {
			return fmt.Errorf("marshal chat meta: %w", err)
		}
		metaJSON = string(raw)
	}
	var nullUser sql.NullString
	if msg.UserID != "" {
		nullUser = sql.NullString{String: msg.UserID, Valid: true}
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO chat_messages (id, kind, user_id, username, body, meta_json, created_at_ms)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		msg.ID, string(msg.Kind), nullUser, msg.Username, msg.Body, metaJSON, msg.CreatedAtMs,
	)
	if err != nil {
		return fmt.Errorf("insert chat message: %w", err)
	}
	return nil
}

// ListRecentChatMessages returns up to limit most recent chat messages in chronological order (oldest -> newest).
func (s *Store) ListRecentChatMessages(ctx context.Context, limit int) ([]domain.ChatMessage, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, kind, COALESCE(user_id, ''), username, body, meta_json, created_at_ms
		 FROM chat_messages
		 ORDER BY created_at_ms DESC, rowid DESC
		 LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list chat messages: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.ChatMessage, 0)
	for rows.Next() {
		var m domain.ChatMessage
		var kindStr, metaJSON string
		if err := rows.Scan(&m.ID, &kindStr, &m.UserID, &m.Username, &m.Body, &metaJSON, &m.CreatedAtMs); err != nil {
			return nil, fmt.Errorf("scan chat message: %w", err)
		}
		m.Kind = domain.ChatMessageKind(kindStr)
		if metaJSON != "" && metaJSON != "{}" {
			var meta map[string]any
			if err := json.Unmarshal([]byte(metaJSON), &meta); err == nil {
				m.Meta = meta
			}
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate chat messages: %w", err)
	}

	// Reverse into chronological order (oldest -> newest).
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// EnsureBotUser creates a bot user (if missing) or tops up its balance via ledger entries
// so bot wagers remain 100% ledger-reconciled without calling external payment services.
func (s *Store) EnsureBotUser(ctx context.Context, botID, username string, minBalanceMinor, topUpBalanceMinor int64) (domain.User, error) {
	var out domain.User
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UTC()
		nowStr := formatTime(now)

		var u domain.User
		var isGuest, isBot int
		var createdStr, updatedStr string
		qErr := tx.QueryRowContext(ctx,
			`SELECT id, username, is_guest, is_bot, balance_minor, currency, created_at, updated_at
			 FROM users WHERE id = ?`,
			botID,
		).Scan(&u.ID, &u.Username, &isGuest, &isBot, &u.BalanceMinor, &u.Currency, &createdStr, &updatedStr)

		if errors.Is(qErr, sql.ErrNoRows) {
			u = domain.User{
				ID:           botID,
				Username:     username,
				IsGuest:      false,
				IsBot:        true,
				BalanceMinor: 0,
				Currency:     domain.CurrencyUSD,
				CreatedAt:    now,
				UpdatedAt:    now,
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO users (id, username, is_guest, is_bot, auth_token_hash, balance_minor, currency, created_at, updated_at)
				 VALUES (?, ?, 0, 1, NULL, 0, ?, ?, ?)`,
				u.ID, u.Username, u.Currency, nowStr, nowStr,
			); err != nil {
				return fmt.Errorf("insert bot user %s: %w", botID, err)
			}
			if topUpBalanceMinor > 0 {
				bal, err := applyEntryTx(ctx, tx, ledger.Entry{
					UserID:     u.ID,
					Kind:       ledger.EntryDeposit,
					DeltaMinor: topUpBalanceMinor,
					Currency:   u.Currency,
					RefID:      "bot_init_" + u.ID,
					CreatedAt:  now,
				})
				if err != nil {
					return err
				}
				u.BalanceMinor = bal
			}
			out = u
			return nil
		}
		if qErr != nil {
			return fmt.Errorf("query bot user %s: %w", botID, qErr)
		}

		u.IsGuest = isGuest == 1
		u.IsBot = isBot == 1
		if t, err := parseTime(createdStr); err == nil {
			u.CreatedAt = t
		}
		if t, err := parseTime(updatedStr); err == nil {
			u.UpdatedAt = t
		}
		if u.BalanceMinor < minBalanceMinor && topUpBalanceMinor > u.BalanceMinor {
			delta := topUpBalanceMinor - u.BalanceMinor
			bal, err := applyEntryTx(ctx, tx, ledger.Entry{
				UserID:     u.ID,
				Kind:       ledger.EntryDeposit,
				DeltaMinor: delta,
				Currency:   u.Currency,
				RefID:      "bot_topup_" + uuid.NewString(),
				CreatedAt:  now,
			})
			if err != nil {
				return err
			}
			u.BalanceMinor = bal
			u.UpdatedAt = now
		}
		out = u
		return nil
	})
	return out, err
}
