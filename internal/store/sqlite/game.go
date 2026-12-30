package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/ledger"
)

// CreateRound persists a newly created round record.
func (s *Store) CreateRound(ctx context.Context, round domain.RoundRecord) error {
	now := round.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	updated := round.UpdatedAt.UTC()
	if updated.IsZero() {
		updated = now
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO rounds (
			round_id, chain_id, round_index, state, game_hash, previous_game_hash, salt_hex,
			crash_point_x100, crash_time_ms, betting_starts_at_ms, betting_ends_at_ms,
			started_at_ms, crashed_at_ms, bet_count, total_wagered_minor, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		round.RoundID, round.ChainID, round.RoundIndex, string(round.State),
		round.GameHash, round.PreviousGameHash, round.SaltHex,
		round.CrashPointX100, round.CrashTimeMs,
		round.BettingStartsAtMs, round.BettingEndsAtMs,
		nullInt64(round.StartedAtMs), nullInt64(round.CrashedAtMs),
		round.BetCount, round.TotalWageredMinor,
		formatTime(now), formatTime(updated),
	)
	if err != nil {
		return fmt.Errorf("create round: %w", err)
	}
	return nil
}

// UpdateRoundStarted transitions a WAITING round to RUNNING.
func (s *Store) UpdateRoundStarted(ctx context.Context, roundID int64, startedAtMs int64, betCount int, totalWageredMinor int64) error {
	nowStr := formatTime(time.Now().UTC())
	res, err := s.db.ExecContext(ctx,
		`UPDATE rounds
		 SET state = 'RUNNING', started_at_ms = ?, bet_count = ?, total_wagered_minor = ?, updated_at = ?
		 WHERE round_id = ? AND state = 'WAITING'`,
		startedAtMs, betCount, totalWageredMinor, nowStr, roundID,
	)
	if err != nil {
		return fmt.Errorf("update round started: %w", err)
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

// UpdateRoundCrashed transitions a round to CRASHED.
func (s *Store) UpdateRoundCrashed(ctx context.Context, roundID int64, crashedAtMs int64) error {
	nowStr := formatTime(time.Now().UTC())
	res, err := s.db.ExecContext(ctx,
		`UPDATE rounds
		 SET state = 'CRASHED', crashed_at_ms = ?, updated_at = ?
		 WHERE round_id = ? AND state IN ('WAITING', 'RUNNING')`,
		crashedAtMs, nowStr, roundID,
	)
	if err != nil {
		return fmt.Errorf("update round crashed: %w", err)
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

// GetRound retrieves a round by roundID.
func (s *Store) GetRound(ctx context.Context, roundID int64) (domain.RoundRecord, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT round_id, chain_id, round_index, state, game_hash, previous_game_hash, salt_hex,
		        crash_point_x100, crash_time_ms, betting_starts_at_ms, betting_ends_at_ms,
		        started_at_ms, crashed_at_ms, bet_count, total_wagered_minor, created_at, updated_at
		 FROM rounds WHERE round_id = ?`,
		roundID,
	)
	rec, err := scanRound(row)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.RoundRecord{}, ErrNotFound
	}
	if err != nil {
		return domain.RoundRecord{}, fmt.Errorf("get round: %w", err)
	}
	return rec, nil
}

// ListRecentCrashedRounds returns up to limit most recently crashed rounds ordered newest-first.
func (s *Store) ListRecentCrashedRounds(ctx context.Context, limit int) ([]domain.RoundRecord, error) {
	if limit <= 0 {
		limit = 30
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT round_id, chain_id, round_index, state, game_hash, previous_game_hash, salt_hex,
		        crash_point_x100, crash_time_ms, betting_starts_at_ms, betting_ends_at_ms,
		        started_at_ms, crashed_at_ms, bet_count, total_wagered_minor, created_at, updated_at
		 FROM rounds
		 WHERE state = 'CRASHED'
		 ORDER BY round_id DESC
		 LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list crashed rounds: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.RoundRecord
	for rows.Next() {
		rec, err := scanRound(rows)
		if err != nil {
			return nil, fmt.Errorf("scan crashed round: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate crashed rounds: %w", err)
	}
	return out, nil
}

// PlaceBetTx atomically inserts an ACTIVE bet for roundID and debits BET_WAGER from the user's ledger.
func (s *Store) PlaceBetTx(ctx context.Context, bet domain.BetRecord) (int64, error) {
	if bet.RoundID == nil {
		return 0, fmt.Errorf("roundID is required for PlaceBetTx")
	}
	return s.placeBetWithStatusTx(ctx, bet, domain.BetActive)
}

// PlaceQueuedBetTx atomically inserts a QUEUED bet (round_id NULL) and debits BET_WAGER from the user's ledger.
func (s *Store) PlaceQueuedBetTx(ctx context.Context, bet domain.BetRecord) (int64, error) {
	bet.RoundID = nil
	return s.placeBetWithStatusTx(ctx, bet, domain.BetQueued)
}

func (s *Store) placeBetWithStatusTx(ctx context.Context, bet domain.BetRecord, status domain.BetStatus) (int64, error) {
	if bet.AmountMinor <= 0 {
		return 0, domain.ErrInvalidBetAmount
	}
	if bet.AutoCashoutX100 != nil && *bet.AutoCashoutX100 < 101 {
		return 0, domain.ErrInvalidMultiplier
	}
	now := bet.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowStr := formatTime(now)

	var balanceAfter int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO bets (
				bet_id, round_id, user_id, amount_minor, auto_cashout_x100, status,
				payout_minor, profit_minor, is_auto_cashout, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)`,
			bet.BetID, nullInt64(bet.RoundID), bet.UserID, bet.AmountMinor,
			nullInt64(bet.AutoCashoutX100), string(status), nowStr, nowStr,
		); err != nil {
			if isUniqueConstraintErr(err) {
				return ErrBetAlreadyExists
			}
			return fmt.Errorf("insert bet: %w", err)
		}

		var err error
		balanceAfter, err = applyEntryTx(ctx, tx, ledger.Entry{
			UserID:     bet.UserID,
			Kind:       ledger.EntryBetWager,
			DeltaMinor: -bet.AmountMinor,
			Currency:   domain.CurrencyUSD,
			RefID:      bet.BetID,
			CreatedAt:  now,
		})
		return err
	})
	return balanceAfter, err
}

// PromoteQueuedBetsTx promotes all QUEUED bets into the specified WAITING round atomically.
func (s *Store) PromoteQueuedBetsTx(ctx context.Context, roundID int64) ([]domain.BetRecord, error) {
	var promoted []domain.BetRecord
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx,
			`SELECT b.bet_id, b.user_id, u.username, u.is_bot, b.amount_minor, b.auto_cashout_x100, b.created_at
			 FROM bets b
			 JOIN users u ON u.id = b.user_id
			 WHERE b.status = 'QUEUED'
			 ORDER BY b.created_at ASC`,
		)
		if err != nil {
			return fmt.Errorf("query queued bets: %w", err)
		}
		defer func() { _ = rows.Close() }()

		now := time.Now().UTC()
		nowStr := formatTime(now)
		for rows.Next() {
			var b domain.BetRecord
			var isBot int
			var autoCashout sql.NullInt64
			var createdStr string
			if err := rows.Scan(&b.BetID, &b.UserID, &b.Username, &isBot, &b.AmountMinor, &autoCashout, &createdStr); err != nil {
				return fmt.Errorf("scan queued bet: %w", err)
			}
			rid := roundID
			b.RoundID = &rid
			b.IsBot = isBot == 1
			b.Status = domain.BetActive
			if autoCashout.Valid {
				v := autoCashout.Int64
				b.AutoCashoutX100 = &v
			}
			b.CreatedAt, err = parseTime(createdStr)
			if err != nil {
				return fmt.Errorf("parse queued bet created_at: %w", err)
			}
			b.UpdatedAt = now
			promoted = append(promoted, b)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterate queued bets: %w", err)
		}
		_ = rows.Close()
		if len(promoted) == 0 {
			return nil
		}

		res, err := tx.ExecContext(ctx,
			`UPDATE bets SET round_id = ?, status = 'ACTIVE', updated_at = ? WHERE status = 'QUEUED'`,
			roundID, nowStr,
		)
		if err != nil {
			return fmt.Errorf("promote queued bets: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if int(affected) != len(promoted) {
			return fmt.Errorf("promote queued bets count mismatch: got %d want %d", affected, len(promoted))
		}
		return nil
	})
	return promoted, err
}

// ListQueuedBets returns all currently QUEUED bets with user metadata.
func (s *Store) ListQueuedBets(ctx context.Context) ([]domain.BetRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT b.bet_id, b.user_id, u.username, u.is_bot, b.amount_minor, b.auto_cashout_x100, b.created_at, b.updated_at
		 FROM bets b
		 JOIN users u ON u.id = b.user_id
		 WHERE b.status = 'QUEUED'
		 ORDER BY b.created_at ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list queued bets: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []domain.BetRecord
	for rows.Next() {
		var b domain.BetRecord
		var isBot int
		var autoCashout sql.NullInt64
		var createdStr, updatedStr string
		if err := rows.Scan(&b.BetID, &b.UserID, &b.Username, &isBot, &b.AmountMinor, &autoCashout, &createdStr, &updatedStr); err != nil {
			return nil, fmt.Errorf("scan queued bet: %w", err)
		}
		b.IsBot = isBot == 1
		b.Status = domain.BetQueued
		if autoCashout.Valid {
			v := autoCashout.Int64
			b.AutoCashoutX100 = &v
		}
		if b.CreatedAt, err = parseTime(createdStr); err != nil {
			return nil, err
		}
		if b.UpdatedAt, err = parseTime(updatedStr); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// CancelBetTx atomically cancels a QUEUED or ACTIVE bet and refunds BET_CANCEL_REFUND.
func (s *Store) CancelBetTx(ctx context.Context, betID, userID string, amountMinor int64) (int64, error) {
	if amountMinor <= 0 {
		return 0, domain.ErrInvalidBetAmount
	}
	now := time.Now().UTC()
	nowStr := formatTime(now)

	var balanceAfter int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE bets
			 SET status = 'CANCELLED', updated_at = ?
			 WHERE bet_id = ? AND user_id = ? AND amount_minor = ? AND status IN ('QUEUED', 'ACTIVE')`,
			nowStr, betID, userID, amountMinor,
		)
		if err != nil {
			return fmt.Errorf("cancel bet: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return ErrAlreadySettled
		}

		balanceAfter, err = applyEntryTx(ctx, tx, ledger.Entry{
			UserID:     userID,
			Kind:       ledger.EntryBetCancelRefund,
			DeltaMinor: amountMinor,
			Currency:   domain.CurrencyUSD,
			RefID:      betID,
			CreatedAt:  now,
		})
		return err
	})
	return balanceAfter, err
}

// CashoutBetTx atomically marks an ACTIVE bet as CASHED_OUT and credits BET_WIN.
func (s *Store) CashoutBetTx(ctx context.Context, betID, userID string, cashoutX100, payoutMinor, profitMinor int64, isAuto bool) (int64, error) {
	if cashoutX100 < 100 {
		return 0, domain.ErrInvalidMultiplier
	}
	if payoutMinor <= 0 {
		return 0, domain.ErrInvalidBetAmount
	}
	now := time.Now().UTC()
	nowStr := formatTime(now)

	var balanceAfter int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE bets
			 SET status = 'CASHED_OUT', cashout_x100 = ?, payout_minor = ?, profit_minor = ?, is_auto_cashout = ?, updated_at = ?
			 WHERE bet_id = ? AND user_id = ? AND status = 'ACTIVE'`,
			cashoutX100, payoutMinor, profitMinor, boolToInt(isAuto), nowStr, betID, userID,
		)
		if err != nil {
			return fmt.Errorf("cashout bet: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if affected != 1 {
			return ErrAlreadySettled
		}

		balanceAfter, err = applyEntryTx(ctx, tx, ledger.Entry{
			UserID:     userID,
			Kind:       ledger.EntryBetWin,
			DeltaMinor: payoutMinor,
			Currency:   domain.CurrencyUSD,
			RefID:      betID,
			CreatedAt:  now,
		})
		return err
	})
	return balanceAfter, err
}

// BustRemainingBetsTx marks all remaining ACTIVE bets in roundID as BUSTED.
func (s *Store) BustRemainingBetsTx(ctx context.Context, roundID int64) (int64, error) {
	nowStr := formatTime(time.Now().UTC())
	res, err := s.db.ExecContext(ctx,
		`UPDATE bets SET status = 'BUSTED', updated_at = ? WHERE round_id = ? AND status = 'ACTIVE'`,
		nowStr, roundID,
	)
	if err != nil {
		return 0, fmt.Errorf("bust remaining bets: %w", err)
	}
	return res.RowsAffected()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRound(s rowScanner) (domain.RoundRecord, error) {
	var r domain.RoundRecord
	var stateStr, createdStr, updatedStr string
	var startedAt, crashedAt sql.NullInt64
	if err := s.Scan(
		&r.RoundID, &r.ChainID, &r.RoundIndex, &stateStr,
		&r.GameHash, &r.PreviousGameHash, &r.SaltHex,
		&r.CrashPointX100, &r.CrashTimeMs,
		&r.BettingStartsAtMs, &r.BettingEndsAtMs,
		&startedAt, &crashedAt,
		&r.BetCount, &r.TotalWageredMinor, &createdStr, &updatedStr,
	); err != nil {
		return domain.RoundRecord{}, err
	}
	r.State = domain.RoundState(stateStr)
	if startedAt.Valid {
		v := startedAt.Int64
		r.StartedAtMs = &v
	}
	if crashedAt.Valid {
		v := crashedAt.Int64
		r.CrashedAtMs = &v
	}
	var err error
	if r.CreatedAt, err = parseTime(createdStr); err != nil {
		return domain.RoundRecord{}, fmt.Errorf("parse round created_at: %w", err)
	}
	if r.UpdatedAt, err = parseTime(updatedStr); err != nil {
		return domain.RoundRecord{}, fmt.Errorf("parse round updated_at: %w", err)
	}
	return r, nil
}

func nullInt64(v *int64) sql.NullInt64 {
	if v == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *v, Valid: true}
}
