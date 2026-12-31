package bots

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
)

const (
	MinBots          = 0
	MaxBots          = 50
	DefaultBotsCount = 12

	botMinBalanceMinor   = int64(500_000)    // $5,000.00
	botTopUpBalanceMinor = int64(10_000_000) // $100,000.00
)

var ErrInvalidConfig = errors.New("bot count must be between 0 and 50")

var botNames = [MaxBots]string{
	"NovaBot", "PixelAce", "OrbitFox", "LunaBit", "ByteRunner",
	"EchoPulse", "VortexAI", "MintSpark", "ZeroGravity", "TurboKoi",
	"CobaltOwl", "NeonDrift", "SolarHawk", "PrismLynx", "QuasarCub",
	"ZenithRay", "AtlasWave", "DriftKing", "CipherBee", "ApexMoth",
	"Bot_21", "Bot_22", "Bot_23", "Bot_24", "Bot_25",
	"Bot_26", "Bot_27", "Bot_28", "Bot_29", "Bot_30",
	"Bot_31", "Bot_32", "Bot_33", "Bot_34", "Bot_35",
	"Bot_36", "Bot_37", "Bot_38", "Bot_39", "Bot_40",
	"Bot_41", "Bot_42", "Bot_43", "Bot_44", "Bot_45",
	"Bot_46", "Bot_47", "Bot_48", "Bot_49", "Bot_50",
}

// BotStore ensures simulated bot users exist with ledger-reconciled balances.
type BotStore interface {
	EnsureBotUser(ctx context.Context, botID, username string, minBalanceMinor, topUpBalanceMinor int64) (domain.User, error)
}

// BetPlacer submits authoritative bets into the game engine.
type BetPlacer interface {
	PlaceBet(ctx context.Context, req engine.PlaceBetRequest) (engine.PlaceBetResult, error)
}

// Simulator dynamically schedules simulated player bets during WAITING phases.
type Simulator struct {
	store  BotStore
	log    *slog.Logger
	root   context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.RWMutex
	cfg         domain.BotsConfig
	placer      BetPlacer
	roundCancel context.CancelFunc
}

// New constructs a bots Simulator.
func New(store BotStore, initial domain.BotsConfig, logger *slog.Logger) *Simulator {
	if initial.Count < MinBots {
		initial.Count = MinBots
	}
	if initial.Count > MaxBots {
		initial.Count = MaxBots
	}
	if logger == nil {
		logger = slog.Default()
	}
	root, cancel := context.WithCancel(context.Background())
	return &Simulator{
		store:  store,
		log:    logger,
		root:   root,
		cancel: cancel,
		cfg:    initial,
	}
}

// BindPlacer attaches the authoritative game engine after instantiation.
func (s *Simulator) BindPlacer(placer BetPlacer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.placer = placer
}

// GetConfig returns the current runtime bots configuration.
func (s *Simulator) GetConfig() domain.BotsConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// UpdateConfig validates and updates the runtime bots configuration.
func (s *Simulator) UpdateConfig(cfg domain.BotsConfig) (domain.BotsConfig, error) {
	if cfg.Count < MinBots || cfg.Count > MaxBots {
		return domain.BotsConfig{}, ErrInvalidConfig
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	return s.cfg, nil
}

// OnRoundWaiting schedules staggered bot wagers for the given WAITING round.
func (s *Simulator) OnRoundWaiting(roundID int64, waitingDuration time.Duration) {
	s.mu.Lock()
	if s.roundCancel != nil {
		s.roundCancel()
	}
	cfg := s.cfg
	placer := s.placer
	if !cfg.Enabled || cfg.Count <= 0 || placer == nil {
		s.roundCancel = nil
		s.mu.Unlock()
		return
	}
	rctx, rcancel := context.WithCancel(s.root)
	s.roundCancel = rcancel
	s.mu.Unlock()

	maxDelayMs := int64(float64(waitingDuration.Milliseconds()) * 0.65)
	if maxDelayMs < 80 {
		maxDelayMs = 80
	}

	for i := 0; i < cfg.Count; i++ {
		botID := fmt.Sprintf("usr_bot_%02d", i+1)
		username := botNames[i]
		delayRange := maxDelayMs - 40
		if delayRange < 1 {
			delayRange = 1
		}
		delay := time.Duration(40+rand.Int64N(delayRange)) * time.Millisecond
		amountMinor := sampleBotBetMinor()
		autoX100 := sampleBotAutoCashoutX100()

		s.wg.Add(1)
		go func(id, name string, d time.Duration, amt, auto int64) {
			defer s.wg.Done()
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-rctx.Done():
				return
			case <-timer.C:
			}

			if _, err := s.store.EnsureBotUser(rctx, id, name, botMinBalanceMinor, botTopUpBalanceMinor); err != nil {
				if rctx.Err() == nil {
					s.log.Warn("ensure bot user failed", "bot_id", id, "error", err)
				}
				return
			}
			target := auto
			if _, err := placer.PlaceBet(rctx, engine.PlaceBetRequest{
				UserID:          id,
				RoundID:         roundID,
				AmountMinor:     amt,
				AutoCashoutX100: &target,
				QueueIfRunning:  false,
			}); err != nil && rctx.Err() == nil {
				var engErr *engine.EngineError
				if errors.As(err, &engErr) && (engErr.Code == engine.CodeBettingClosed || engErr.Code == engine.CodeEngineStopped || engErr.Code == engine.CodeBetAlreadyExists) {
					return
				}
				s.log.Warn("bot place bet failed", "bot_id", id, "round_id", roundID, "error", err)
			}
		}(botID, username, delay, amountMinor, autoX100)
	}
}

// Stop cancels all scheduled bot timers and waits for goroutines to exit cleanly.
func (s *Simulator) Stop() {
	s.mu.Lock()
	if s.roundCancel != nil {
		s.roundCancel()
		s.roundCancel = nil
	}
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
}

// sampleBotBetMinor yields realistic heavy-tail wager sizes between $1 and $500.
func sampleBotBetMinor() int64 {
	r := rand.IntN(100)
	switch {
	case r < 45:
		// $1 - $15
		return int64(1+rand.IntN(15)) * 100
	case r < 80:
		// $20 - $60
		return int64(20+rand.IntN(41)) * 100
	case r < 95:
		// $75 - $200
		return int64(75+rand.IntN(126)) * 100
	default:
		// $250 - $500
		return int64(250+rand.IntN(251)) * 100
	}
}

// sampleBotAutoCashoutX100 yields heavy-tail target multipliers with ~8% chance >= 10.00x.
func sampleBotAutoCashoutX100() int64 {
	r := rand.IntN(100)
	switch {
	case r < 40:
		return int64(115 + rand.IntN(86)) // 1.15x - 2.00x
	case r < 72:
		return int64(205 + rand.IntN(196)) // 2.05x - 4.00x
	case r < 92:
		return int64(410 + rand.IntN(540)) // 4.10x - 9.49x
	default:
		return int64(1000 + rand.IntN(1501)) // 10.00x - 25.00x (big-win chat candidate)
	}
}
