package engine

import (
	"context"

	"github.com/brionac626/bustabit-backend/internal/domain"
)

// Repository defines persistence operations required by the authoritative game engine.
type Repository interface {
	GetUser(ctx context.Context, userID string) (domain.User, error)
	GetBalance(ctx context.Context, userID string) (int64, error)
	GetActiveChainMeta(ctx context.Context) (domain.HashChainMeta, error)
	RemainingChainHashes(ctx context.Context) (int, error)
	ConsumeNextChainHash(ctx context.Context) (domain.ChainRoundSeed, error)
	CreateRound(ctx context.Context, round domain.RoundRecord) error
	UpdateRoundStarted(ctx context.Context, roundID int64, startedAtMs int64, betCount int, totalWageredMinor int64) error
	UpdateRoundCrashed(ctx context.Context, roundID int64, crashedAtMs int64) error
	ListRecentCrashedRounds(ctx context.Context, limit int) ([]domain.RoundRecord, error)
	PlaceBetTx(ctx context.Context, bet domain.BetRecord) (balanceAfterMinor int64, err error)
	PlaceQueuedBetTx(ctx context.Context, bet domain.BetRecord) (balanceAfterMinor int64, err error)
	PromoteQueuedBetsTx(ctx context.Context, roundID int64) ([]domain.BetRecord, error)
	ListQueuedBets(ctx context.Context) ([]domain.BetRecord, error)
	CancelBetTx(ctx context.Context, betID, userID string, amountMinor int64) (balanceAfterMinor int64, err error)
	CashoutBetTx(ctx context.Context, betID, userID string, cashoutX100, payoutMinor, profitMinor int64, isAuto bool) (balanceAfterMinor int64, err error)
	BustRemainingBetsTx(ctx context.Context, roundID int64) (int64, error)
}
