package bots_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/bots"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

type spyPlacer struct {
	mu   sync.Mutex
	reqs []engine.PlaceBetRequest
}

func (s *spyPlacer) PlaceBet(_ context.Context, req engine.PlaceBetRequest) (engine.PlaceBetResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reqs = append(s.reqs, req)
	return engine.PlaceBetResult{}, nil
}

func (s *spyPlacer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reqs)
}

func TestBotsSimulatorConfigAndScheduling(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	sim := bots.New(store, domain.BotsConfig{Enabled: true, Count: 8}, nil)
	defer sim.Stop()

	if _, err := sim.UpdateConfig(domain.BotsConfig{Enabled: true, Count: -1}); !errors.Is(err, bots.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for -1, got %v", err)
	}
	if _, err := sim.UpdateConfig(domain.BotsConfig{Enabled: true, Count: 51}); !errors.Is(err, bots.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for 51, got %v", err)
	}

	placer := &spyPlacer{}
	sim.BindPlacer(placer)

	// Disabled bots place zero bets.
	if _, err := sim.UpdateConfig(domain.BotsConfig{Enabled: false, Count: 10}); err != nil {
		t.Fatalf("disable bots failed: %v", err)
	}
	sim.OnRoundWaiting(1, 200*time.Millisecond)
	time.Sleep(180 * time.Millisecond)
	if placer.count() != 0 {
		t.Fatalf("expected 0 bets when disabled, got %d", placer.count())
	}

	// Enabled with 6 bots places all 6 bets and keeps ledger reconciled.
	if _, err := sim.UpdateConfig(domain.BotsConfig{Enabled: true, Count: 6}); err != nil {
		t.Fatalf("enable bots failed: %v", err)
	}
	sim.OnRoundWaiting(2, 200*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for placer.count() < 6 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if placer.count() != 6 {
		t.Fatalf("expected 6 bot bets, got %d", placer.count())
	}

	for i := 1; i <= 6; i++ {
		id := "usr_bot_0" + string(rune('0'+i))
		bal, sum, ok, err := store.ReconcileUserBalance(ctx, id)
		if err != nil || !ok || bal != sum {
			t.Fatalf("bot %s reconcile failed: bal=%d sum=%d ok=%v err=%v", id, bal, sum, ok, err)
		}
	}
}
