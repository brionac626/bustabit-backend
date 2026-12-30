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
	"github.com/brionac626/bustabit-backend/internal/payment"
)

// WebhookProcessResult reports the outcome of an atomic webhook processing transaction.
type WebhookProcessResult struct {
	AlreadyProcessed  bool
	Ignored           bool
	Tx                domain.WalletTx
	BalanceChanged    bool
	BalanceAfterMinor int64
	NotifyReason      string
}

// CreateDepositTx creates a PENDING deposit wallet_tx idempotently on (user_id, idempotency_key).
func (s *Store) CreateDepositTx(ctx context.Context, tx domain.WalletTx) (stored domain.WalletTx, reused bool, err error) {
	err = s.withTx(ctx, func(sqlTx *sql.Tx) error {
		if tx.IdempotencyKey != "" {
			existing, findErr := getWalletTxByIdempotencyTx(ctx, sqlTx, tx.UserID, tx.IdempotencyKey)
			if findErr == nil {
				if existing.Direction != domain.WalletDirectionDeposit {
					return domain.ErrIdempotencyConflict
				}
				stored = existing
				reused = true
				return nil
			}
			if !errors.Is(findErr, domain.ErrNotFound) {
				return findErr
			}
		}

		var exists int
		if qErr := sqlTx.QueryRowContext(ctx, `SELECT 1 FROM users WHERE id = ?`, tx.UserID).Scan(&exists); errors.Is(qErr, sql.ErrNoRows) {
			return ledger.ErrUserNotFound
		} else if qErr != nil {
			return fmt.Errorf("verify deposit user: %w", qErr)
		}

		now := tx.CreatedAt.UTC()
		if now.IsZero() {
			now = time.Now().UTC()
		}
		currency := normalizeCurrency(tx.Currency)
		tx.Direction = domain.WalletDirectionDeposit
		tx.Status = domain.WalletTxPending
		tx.Currency = currency
		tx.CreatedAt = now
		tx.UpdatedAt = now

		if err := insertWalletTx(ctx, sqlTx, tx); err != nil {
			return err
		}
		stored = tx
		return nil
	})
	return stored, reused, err
}

// CreateWithdrawalTx atomically inserts a PENDING withdrawal wallet_tx and freezes funds via WITHDRAW_LOCK.
func (s *Store) CreateWithdrawalTx(ctx context.Context, tx domain.WalletTx) (stored domain.WalletTx, balanceAfter int64, reused bool, err error) {
	err = s.withTx(ctx, func(sqlTx *sql.Tx) error {
		if tx.IdempotencyKey != "" {
			existing, findErr := getWalletTxByIdempotencyTx(ctx, sqlTx, tx.UserID, tx.IdempotencyKey)
			if findErr == nil {
				if existing.Direction != domain.WalletDirectionWithdraw {
					return domain.ErrIdempotencyConflict
				}
				if bErr := sqlTx.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, tx.UserID).Scan(&balanceAfter); bErr != nil {
					return fmt.Errorf("query balance for reused withdrawal: %w", bErr)
				}
				stored = existing
				reused = true
				return nil
			}
			if !errors.Is(findErr, domain.ErrNotFound) {
				return findErr
			}
		}

		now := tx.CreatedAt.UTC()
		if now.IsZero() {
			now = time.Now().UTC()
		}
		currency := normalizeCurrency(tx.Currency)
		tx.Direction = domain.WalletDirectionWithdraw
		tx.Status = domain.WalletTxPending
		tx.Currency = currency
		tx.CreatedAt = now
		tx.UpdatedAt = now

		if err := insertWalletTx(ctx, sqlTx, tx); err != nil {
			return err
		}

		nextBal, applyErr := applyEntryTx(ctx, sqlTx, ledger.Entry{
			UserID:     tx.UserID,
			Kind:       ledger.EntryWithdrawLock,
			DeltaMinor: -tx.AmountMinor,
			Currency:   currency,
			RefID:      tx.TxID,
			CreatedAt:  now,
		})
		if applyErr != nil {
			return applyErr
		}
		stored = tx
		balanceAfter = nextBal
		return nil
	})
	return stored, balanceAfter, reused, err
}

// SetWalletTxProviderRef records provider_ref_id and optional checkout_url without overwriting status.
func (s *Store) SetWalletTxProviderRef(ctx context.Context, txID, providerRefID, checkoutURL string) (domain.WalletTx, error) {
	var out domain.WalletTx
	err := s.withTx(ctx, func(sqlTx *sql.Tx) error {
		nowStr := formatTime(time.Now().UTC())
		res, err := sqlTx.ExecContext(ctx,
			`UPDATE wallet_txs
			 SET provider_ref_id = CASE WHEN ? <> '' THEN ? ELSE provider_ref_id END,
			     checkout_url = CASE WHEN ? <> '' THEN ? ELSE checkout_url END,
			     updated_at = ?
			 WHERE tx_id = ?`,
			providerRefID, providerRefID,
			checkoutURL, checkoutURL,
			nowStr, txID,
		)
		if err != nil {
			return fmt.Errorf("update wallet_tx provider ref: %w", err)
		}
		affected, _ := res.RowsAffected()
		if affected == 0 {
			return domain.ErrNotFound
		}
		out, err = getWalletTxByIDTx(ctx, sqlTx, txID)
		return err
	})
	return out, err
}

// FailDepositTx marks a PENDING deposit as FAILED if the upstream PSP creation call fails.
func (s *Store) FailDepositTx(ctx context.Context, txID, failureCode, failureReason string) (domain.WalletTx, error) {
	var out domain.WalletTx
	err := s.withTx(ctx, func(sqlTx *sql.Tx) error {
		nowStr := formatTime(time.Now().UTC())
		if _, err := sqlTx.ExecContext(ctx,
			`UPDATE wallet_txs
			 SET status = ?, failure_code = ?, failure_reason = ?, updated_at = ?
			 WHERE tx_id = ? AND direction = ? AND status = ?`,
			string(domain.WalletTxFailed), failureCode, failureReason, nowStr,
			txID, string(domain.WalletDirectionDeposit), string(domain.WalletTxPending),
		); err != nil {
			return fmt.Errorf("mark deposit failed: %w", err)
		}
		var getErr error
		out, getErr = getWalletTxByIDTx(ctx, sqlTx, txID)
		return getErr
	})
	return out, err
}

// FailAndRefundWithdrawalTx atomically marks a non-terminal withdrawal FAILED and refunds locked funds.
func (s *Store) FailAndRefundWithdrawalTx(ctx context.Context, txID, failureCode, failureReason string) (updated domain.WalletTx, balanceAfter int64, refunded bool, err error) {
	err = s.withTx(ctx, func(sqlTx *sql.Tx) error {
		cur, getErr := getWalletTxByIDTx(ctx, sqlTx, txID)
		if getErr != nil {
			return getErr
		}
		if cur.Status.IsTerminal() {
			if bErr := sqlTx.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, cur.UserID).Scan(&balanceAfter); bErr != nil {
				return fmt.Errorf("query balance for terminal withdrawal: %w", bErr)
			}
			updated = cur
			return nil
		}

		now := time.Now().UTC()
		nowStr := formatTime(now)
		if _, err := sqlTx.ExecContext(ctx,
			`UPDATE wallet_txs
			 SET status = ?, failure_code = ?, failure_reason = ?, updated_at = ?
			 WHERE tx_id = ?`,
			string(domain.WalletTxFailed), failureCode, failureReason, nowStr, txID,
		); err != nil {
			return fmt.Errorf("update withdrawal failed: %w", err)
		}

		nextBal, applyErr := applyEntryTx(ctx, sqlTx, ledger.Entry{
			UserID:     cur.UserID,
			Kind:       ledger.EntryWithdrawRefund,
			DeltaMinor: cur.AmountMinor,
			Currency:   cur.Currency,
			RefID:      cur.TxID,
			CreatedAt:  now,
		})
		if errors.Is(applyErr, ledger.ErrDuplicateEntry) {
			if bErr := sqlTx.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, cur.UserID).Scan(&balanceAfter); bErr != nil {
				return fmt.Errorf("query balance after dup refund: %w", bErr)
			}
		} else if applyErr != nil {
			return applyErr
		} else {
			balanceAfter = nextBal
			refunded = true
		}

		cur.Status = domain.WalletTxFailed
		cur.FailureCode = failureCode
		cur.FailureReason = failureReason
		cur.UpdatedAt = now
		updated = cur
		return nil
	})
	return updated, balanceAfter, refunded, err
}

// GetWalletTx retrieves a single wallet transaction by tx_id.
func (s *Store) GetWalletTx(ctx context.Context, txID string) (domain.WalletTx, error) {
	return getWalletTxByID(ctx, s.db, txID)
}

// ListWalletTxs returns up to limit most recent wallet transactions for a user.
func (s *Store) ListWalletTxs(ctx context.Context, userID string, limit int) ([]domain.WalletTx, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT tx_id, user_id, direction, status, amount_minor, currency,
		        COALESCE(idempotency_key, ''), COALESCE(provider_ref_id, ''),
		        COALESCE(checkout_url, ''), COALESCE(destination, ''),
		        COALESCE(failure_code, ''), COALESCE(failure_reason, ''),
		        created_at, updated_at
		 FROM wallet_txs
		 WHERE user_id = ?
		 ORDER BY created_at DESC, rowid DESC
		 LIMIT ?`,
		userID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list wallet txs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]domain.WalletTx, 0)
	for rows.Next() {
		tx, err := scanWalletTx(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, tx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate wallet txs: %w", err)
	}
	return out, nil
}

// ProcessWebhookEventTx deduplicates event_id and applies wallet state + ledger changes in a single transaction.
func (s *Store) ProcessWebhookEventTx(ctx context.Context, evt payment.WebhookEvent, rawPayload string) (WebhookProcessResult, error) {
	var res WebhookProcessResult
	err := s.withTx(ctx, func(sqlTx *sql.Tx) error {
		now := time.Now().UTC()
		nowStr := formatTime(now)

		if _, err := sqlTx.ExecContext(ctx,
			`INSERT INTO webhook_events (event_id, event_type, resource_id, payload_json, processed_at)
			 VALUES (?, ?, ?, ?, ?)`,
			evt.EventID, evt.EventType, evt.ResourceID, rawPayload, nowStr,
		); err != nil {
			if isUniqueConstraintErr(err) {
				res.AlreadyProcessed = true
				return nil
			}
			return fmt.Errorf("insert webhook event: %w", err)
		}

		tx, findErr := findWalletTxForWebhookTx(ctx, sqlTx, evt.OrderID, evt.ResourceID)
		if errors.Is(findErr, domain.ErrNotFound) {
			res.Ignored = true
			return nil
		}
		if findErr != nil {
			return findErr
		}

		if tx.ProviderRefID == "" && evt.ResourceID != "" {
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET provider_ref_id = ?, updated_at = ? WHERE tx_id = ?`,
				evt.ResourceID, nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("backfill provider_ref_id: %w", err)
			}
			tx.ProviderRefID = evt.ResourceID
		}

		if tx.Status.IsTerminal() {
			res.Tx = tx
			res.Ignored = true
			return nil
		}

		queryBalance := func() (int64, error) {
			var bal int64
			if err := sqlTx.QueryRowContext(ctx, `SELECT balance_minor FROM users WHERE id = ?`, tx.UserID).Scan(&bal); err != nil {
				return 0, fmt.Errorf("query user balance in webhook tx: %w", err)
			}
			return bal, nil
		}

		switch evt.EventType {
		case "payment.succeeded":
			if tx.Direction != domain.WalletDirectionDeposit {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs
				 SET status = ?, failure_code = '', failure_reason = '', updated_at = ?
				 WHERE tx_id = ?`,
				string(domain.WalletTxSucceeded), nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark deposit succeeded: %w", err)
			}
			nextBal, applyErr := applyEntryTx(ctx, sqlTx, ledger.Entry{
				UserID:     tx.UserID,
				Kind:       ledger.EntryDeposit,
				DeltaMinor: tx.AmountMinor,
				Currency:   tx.Currency,
				RefID:      tx.TxID,
				CreatedAt:  now,
			})
			if errors.Is(applyErr, ledger.ErrDuplicateEntry) {
				bal, bErr := queryBalance()
				if bErr != nil {
					return bErr
				}
				res.BalanceAfterMinor = bal
			} else if applyErr != nil {
				return applyErr
			} else {
				res.BalanceChanged = true
				res.BalanceAfterMinor = nextBal
			}
			tx.Status = domain.WalletTxSucceeded
			tx.FailureCode = ""
			tx.FailureReason = ""
			tx.UpdatedAt = now
			res.Tx = tx
			res.NotifyReason = "DEPOSIT"

		case "payment.failed":
			if tx.Direction != domain.WalletDirectionDeposit {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET status = ?, failure_code = ?, failure_reason = ?, updated_at = ? WHERE tx_id = ?`,
				string(domain.WalletTxFailed), evt.FailureCode, evt.FailureReason, nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark deposit failed: %w", err)
			}
			bal, bErr := queryBalance()
			if bErr != nil {
				return bErr
			}
			tx.Status = domain.WalletTxFailed
			tx.FailureCode = evt.FailureCode
			tx.FailureReason = evt.FailureReason
			tx.UpdatedAt = now
			res.Tx = tx
			res.BalanceAfterMinor = bal
			res.NotifyReason = "DEPOSIT_FAILED"

		case "payment.expired":
			if tx.Direction != domain.WalletDirectionDeposit {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET status = ?, failure_code = ?, failure_reason = ?, updated_at = ? WHERE tx_id = ?`,
				string(domain.WalletTxExpired), evt.FailureCode, evt.FailureReason, nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark deposit expired: %w", err)
			}
			bal, bErr := queryBalance()
			if bErr != nil {
				return bErr
			}
			tx.Status = domain.WalletTxExpired
			tx.FailureCode = evt.FailureCode
			tx.FailureReason = evt.FailureReason
			tx.UpdatedAt = now
			res.Tx = tx
			res.BalanceAfterMinor = bal
			res.NotifyReason = "DEPOSIT_EXPIRED"

		case "payout.processing":
			if tx.Direction != domain.WalletDirectionWithdraw || tx.Status != domain.WalletTxPending {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET status = ?, updated_at = ? WHERE tx_id = ?`,
				string(domain.WalletTxProcessing), nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark payout processing: %w", err)
			}
			bal, bErr := queryBalance()
			if bErr != nil {
				return bErr
			}
			tx.Status = domain.WalletTxProcessing
			tx.UpdatedAt = now
			res.Tx = tx
			res.BalanceAfterMinor = bal
			res.NotifyReason = "PAYOUT_PROCESSING"

		case "payout.succeeded":
			if tx.Direction != domain.WalletDirectionWithdraw {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET status = ?, failure_code = '', failure_reason = '', updated_at = ? WHERE tx_id = ?`,
				string(domain.WalletTxSucceeded), nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark payout succeeded: %w", err)
			}
			bal, bErr := queryBalance()
			if bErr != nil {
				return bErr
			}
			tx.Status = domain.WalletTxSucceeded
			tx.FailureCode = ""
			tx.FailureReason = ""
			tx.UpdatedAt = now
			res.Tx = tx
			res.BalanceAfterMinor = bal
			res.NotifyReason = "PAYOUT_SUCCEEDED"

		case "payout.failed":
			if tx.Direction != domain.WalletDirectionWithdraw {
				res.Tx = tx
				res.Ignored = true
				return nil
			}
			if _, err := sqlTx.ExecContext(ctx,
				`UPDATE wallet_txs SET status = ?, failure_code = ?, failure_reason = ?, updated_at = ? WHERE tx_id = ?`,
				string(domain.WalletTxFailed), evt.FailureCode, evt.FailureReason, nowStr, tx.TxID,
			); err != nil {
				return fmt.Errorf("mark payout failed: %w", err)
			}
			nextBal, applyErr := applyEntryTx(ctx, sqlTx, ledger.Entry{
				UserID:     tx.UserID,
				Kind:       ledger.EntryWithdrawRefund,
				DeltaMinor: tx.AmountMinor,
				Currency:   tx.Currency,
				RefID:      tx.TxID,
				CreatedAt:  now,
			})
			if errors.Is(applyErr, ledger.ErrDuplicateEntry) {
				bal, bErr := queryBalance()
				if bErr != nil {
					return bErr
				}
				res.BalanceAfterMinor = bal
			} else if applyErr != nil {
				return applyErr
			} else {
				res.BalanceChanged = true
				res.BalanceAfterMinor = nextBal
			}
			tx.Status = domain.WalletTxFailed
			tx.FailureCode = evt.FailureCode
			tx.FailureReason = evt.FailureReason
			tx.UpdatedAt = now
			res.Tx = tx
			res.NotifyReason = "WITHDRAW_REFUND"

		default:
			res.Tx = tx
			res.Ignored = true
		}

		return nil
	})
	return res, err
}

func insertWalletTx(ctx context.Context, sqlTx *sql.Tx, tx domain.WalletTx) error {
	_, err := sqlTx.ExecContext(ctx,
		`INSERT INTO wallet_txs (
			tx_id, user_id, direction, status, amount_minor, currency,
			idempotency_key, provider_ref_id, checkout_url, destination,
			failure_code, failure_reason, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tx.TxID, tx.UserID, string(tx.Direction), string(tx.Status), tx.AmountMinor, tx.Currency,
		nullIfEmpty(tx.IdempotencyKey), nullIfEmpty(tx.ProviderRefID), nullIfEmpty(tx.CheckoutURL), nullIfEmpty(tx.Destination),
		nullIfEmpty(tx.FailureCode), nullIfEmpty(tx.FailureReason),
		formatTime(tx.CreatedAt), formatTime(tx.UpdatedAt),
	)
	if err != nil {
		return fmt.Errorf("insert wallet_tx: %w", err)
	}
	return nil
}

func findWalletTxForWebhookTx(ctx context.Context, sqlTx *sql.Tx, orderID, resourceID string) (domain.WalletTx, error) {
	if orderID != "" {
		tx, err := getWalletTxByIDTx(ctx, sqlTx, orderID)
		if err == nil {
			return tx, nil
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return domain.WalletTx{}, err
		}
	}
	if resourceID != "" {
		return scanWalletTx(sqlTx.QueryRowContext(ctx,
			`SELECT tx_id, user_id, direction, status, amount_minor, currency,
			        COALESCE(idempotency_key, ''), COALESCE(provider_ref_id, ''),
			        COALESCE(checkout_url, ''), COALESCE(destination, ''),
			        COALESCE(failure_code, ''), COALESCE(failure_reason, ''),
			        created_at, updated_at
			 FROM wallet_txs
			 WHERE provider_ref_id = ?`,
			resourceID,
		))
	}
	return domain.WalletTx{}, domain.ErrNotFound
}

func getWalletTxByIdempotencyTx(ctx context.Context, sqlTx *sql.Tx, userID, idemKey string) (domain.WalletTx, error) {
	return scanWalletTx(sqlTx.QueryRowContext(ctx,
		`SELECT tx_id, user_id, direction, status, amount_minor, currency,
		        COALESCE(idempotency_key, ''), COALESCE(provider_ref_id, ''),
		        COALESCE(checkout_url, ''), COALESCE(destination, ''),
		        COALESCE(failure_code, ''), COALESCE(failure_reason, ''),
		        created_at, updated_at
		 FROM wallet_txs
		 WHERE user_id = ? AND idempotency_key = ?`,
		userID, idemKey,
	))
}

func getWalletTxByIDTx(ctx context.Context, sqlTx *sql.Tx, txID string) (domain.WalletTx, error) {
	return scanWalletTx(sqlTx.QueryRowContext(ctx,
		`SELECT tx_id, user_id, direction, status, amount_minor, currency,
		        COALESCE(idempotency_key, ''), COALESCE(provider_ref_id, ''),
		        COALESCE(checkout_url, ''), COALESCE(destination, ''),
		        COALESCE(failure_code, ''), COALESCE(failure_reason, ''),
		        created_at, updated_at
		 FROM wallet_txs
		 WHERE tx_id = ?`,
		txID,
	))
}

func getWalletTxByID(ctx context.Context, db *sql.DB, txID string) (domain.WalletTx, error) {
	return scanWalletTx(db.QueryRowContext(ctx,
		`SELECT tx_id, user_id, direction, status, amount_minor, currency,
		        COALESCE(idempotency_key, ''), COALESCE(provider_ref_id, ''),
		        COALESCE(checkout_url, ''), COALESCE(destination, ''),
		        COALESCE(failure_code, ''), COALESCE(failure_reason, ''),
		        created_at, updated_at
		 FROM wallet_txs
		 WHERE tx_id = ?`,
		txID,
	))
}

func scanWalletTx(row rowScanner) (domain.WalletTx, error) {
	var tx domain.WalletTx
	var dirStr, statusStr, createdStr, updatedStr string
	err := row.Scan(
		&tx.TxID, &tx.UserID, &dirStr, &statusStr, &tx.AmountMinor, &tx.Currency,
		&tx.IdempotencyKey, &tx.ProviderRefID, &tx.CheckoutURL, &tx.Destination,
		&tx.FailureCode, &tx.FailureReason, &createdStr, &updatedStr,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.WalletTx{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.WalletTx{}, fmt.Errorf("scan wallet_tx: %w", err)
	}
	tx.Direction = domain.WalletDirection(dirStr)
	tx.Status = domain.WalletTxStatus(statusStr)
	if t, err := parseTime(createdStr); err != nil {
		return domain.WalletTx{}, fmt.Errorf("parse wallet_tx created_at: %w", err)
	} else {
		tx.CreatedAt = t
	}
	if t, err := parseTime(updatedStr); err != nil {
		return domain.WalletTx{}, fmt.Errorf("parse wallet_tx updated_at: %w", err)
	} else {
		tx.UpdatedAt = t
	}
	return tx, nil
}

func normalizeCurrency(cur string) string {
	c := strings.ToUpper(strings.TrimSpace(cur))
	if c == "" {
		return domain.CurrencyUSD
	}
	return c
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
