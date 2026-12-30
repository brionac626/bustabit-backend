package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
)

// ImportHashChain inserts a precomputed reverse SHA-256 hash chain in a single transaction.
// hashes[0] must be H_1 (round 1, hashing directly to meta.TerminatingHash).
func (s *Store) ImportHashChain(ctx context.Context, meta domain.HashChainMeta, hashes []string, replace bool) error {
	if len(hashes) == 0 {
		return fmt.Errorf("hashes must not be empty")
	}
	now := meta.CreatedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nextRoundID := meta.NextRoundID
	if nextRoundID <= 0 {
		nextRoundID = 1
	}

	return s.withTx(ctx, func(tx *sql.Tx) error {
		var activeCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(1) FROM hash_chain_meta WHERE is_active = 1`).Scan(&activeCount); err != nil {
			return fmt.Errorf("check active chain: %w", err)
		}
		if activeCount > 0 {
			if !replace {
				return ErrChainAlreadyExists
			}
			var maxRoundID sql.NullInt64
			if err := tx.QueryRowContext(ctx, `SELECT MAX(round_id) FROM rounds`).Scan(&maxRoundID); err != nil {
				return fmt.Errorf("query max round_id: %w", err)
			}
			if maxRoundID.Valid && nextRoundID <= maxRoundID.Int64 {
				nextRoundID = maxRoundID.Int64 + 1
			}
			if _, err := tx.ExecContext(ctx, `UPDATE hash_chain_meta SET is_active = 0 WHERE is_active = 1`); err != nil {
				return fmt.Errorf("deactivate existing chain: %w", err)
			}
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO hash_chain_meta (chain_id, salt_hex, terminating_hash, chain_length, house_edge_pct, max_cap_x100, next_round_id, is_active, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)`,
			meta.ChainID, meta.SaltHex, meta.TerminatingHash, len(hashes), meta.HouseEdgePct, meta.MaxCapX100, nextRoundID, formatTime(now),
		); err != nil {
			return fmt.Errorf("insert hash_chain_meta: %w", err)
		}

		stmt, err := tx.PrepareContext(ctx,
			`INSERT INTO hash_chain (chain_id, round_index, game_hash, used) VALUES (?, ?, ?, 0)`,
		)
		if err != nil {
			return fmt.Errorf("prepare hash_chain insert: %w", err)
		}
		defer func() { _ = stmt.Close() }()

		for i, h := range hashes {
			if _, err := stmt.ExecContext(ctx, meta.ChainID, i+1, h); err != nil {
				return fmt.Errorf("insert hash_chain[%d]: %w", i+1, err)
			}
		}
		return nil
	})
}

// GetActiveChainMeta returns metadata for the currently active hash chain.
func (s *Store) GetActiveChainMeta(ctx context.Context) (domain.HashChainMeta, error) {
	var m domain.HashChainMeta
	var isActive int
	var createdStr string
	err := s.db.QueryRowContext(ctx,
		`SELECT chain_id, salt_hex, terminating_hash, chain_length, house_edge_pct, max_cap_x100, next_round_id, is_active, created_at
		 FROM hash_chain_meta
		 WHERE is_active = 1
		 ORDER BY created_at DESC
		 LIMIT 1`,
	).Scan(&m.ChainID, &m.SaltHex, &m.TerminatingHash, &m.ChainLength, &m.HouseEdgePct, &m.MaxCapX100, &m.NextRoundID, &isActive, &createdStr)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.HashChainMeta{}, ErrNotFound
	}
	if err != nil {
		return domain.HashChainMeta{}, fmt.Errorf("get active chain meta: %w", err)
	}
	m.IsActive = isActive == 1
	m.CreatedAt, err = parseTime(createdStr)
	if err != nil {
		return domain.HashChainMeta{}, fmt.Errorf("parse chain created_at: %w", err)
	}
	return m, nil
}

// RemainingChainHashes returns the count of unused hashes in the active chain.
func (s *Store) RemainingChainHashes(ctx context.Context) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(1)
		 FROM hash_chain hc
		 JOIN hash_chain_meta m ON m.chain_id = hc.chain_id
		 WHERE m.is_active = 1 AND hc.used = 0`,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count remaining chain hashes: %w", err)
	}
	return count, nil
}

// ConsumeNextChainHash atomically marks the next unused hash as used and advances next_round_id.
func (s *Store) ConsumeNextChainHash(ctx context.Context) (domain.ChainRoundSeed, error) {
	var seed domain.ChainRoundSeed
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var m domain.HashChainMeta
		err := tx.QueryRowContext(ctx,
			`SELECT chain_id, salt_hex, terminating_hash, house_edge_pct, max_cap_x100, next_round_id
			 FROM hash_chain_meta
			 WHERE is_active = 1
			 ORDER BY created_at DESC
			 LIMIT 1`,
		).Scan(&m.ChainID, &m.SaltHex, &m.TerminatingHash, &m.HouseEdgePct, &m.MaxCapX100, &m.NextRoundID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrChainExhausted
		}
		if err != nil {
			return fmt.Errorf("query active chain meta: %w", err)
		}

		var roundIndex int64
		var gameHash string
		err = tx.QueryRowContext(ctx,
			`SELECT round_index, game_hash
			 FROM hash_chain
			 WHERE chain_id = ? AND used = 0
			 ORDER BY round_index ASC
			 LIMIT 1`,
			m.ChainID,
		).Scan(&roundIndex, &gameHash)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrChainExhausted
		}
		if err != nil {
			return fmt.Errorf("query next unused hash: %w", err)
		}

		prevHash := m.TerminatingHash
		if roundIndex > 1 {
			if err := tx.QueryRowContext(ctx,
				`SELECT game_hash FROM hash_chain WHERE chain_id = ? AND round_index = ?`,
				m.ChainID, roundIndex-1,
			).Scan(&prevHash); err != nil {
				return fmt.Errorf("query previous hash: %w", err)
			}
		}

		res, err := tx.ExecContext(ctx,
			`UPDATE hash_chain SET used = 1 WHERE chain_id = ? AND round_index = ? AND used = 0`,
			m.ChainID, roundIndex,
		)
		if err != nil {
			return fmt.Errorf("mark hash used: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil || affected != 1 {
			return fmt.Errorf("mark hash used affected %d rows", affected)
		}

		if _, err := tx.ExecContext(ctx,
			`UPDATE hash_chain_meta SET next_round_id = ? WHERE chain_id = ?`,
			m.NextRoundID+1, m.ChainID,
		); err != nil {
			return fmt.Errorf("advance next_round_id: %w", err)
		}

		seed = domain.ChainRoundSeed{
			ChainID:          m.ChainID,
			RoundID:          m.NextRoundID,
			RoundIndex:       roundIndex,
			GameHash:         gameHash,
			PreviousGameHash: prevHash,
			TerminatingHash:  m.TerminatingHash,
			SaltHex:          m.SaltHex,
			HouseEdgePct:     m.HouseEdgePct,
			MaxCapX100:       m.MaxCapX100,
		}
		return nil
	})
	return seed, err
}
