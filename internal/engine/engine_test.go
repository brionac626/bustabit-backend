package engine

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/realtime"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

var _ Repository = (*sqlite.Store)(nil)

const (
	// Golden vector hashes from bustabit-hub/specs/game-math-and-vectors.json
	hashInstantBust100 = "7a25f3601679f4133804438e4e8bbf0f07893bf7fc8f1cfdeea17f41f6d2abe8" // 1.00x
	hashCrash143       = "c7e108f9417b464317ccf76cd211cfa240957f51af5c9cee2e527a584d9c3729" // 1.43x (crashTimeMs = 5961)
	hashCrash280       = "fd112156fe0f4904c4f8ffa3e5fa7d5d572400fafd5c98c20957862b0c70e712" // 2.80x
	hashCrash750       = "44ffef016cb65e576511a1921251e57e1b2c6c52c2ac61e6f4460859604f3666" // 7.50x
)

type fakeTimer struct {
	ch       chan time.Time
	deadline time.Time
	stopped  bool
	fired    bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }
func (t *fakeTimer) Stop() bool {
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	return true
}

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) SetNow(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func (c *fakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	ft := &fakeTimer{
		ch:       make(chan time.Time, 1),
		deadline: c.now.Add(d),
	}
	if d <= 0 {
		ft.fired = true
		ft.ch <- c.now
	} else {
		c.timers = append(c.timers, ft)
	}
	return ft
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	c.now = target
	var remaining []*fakeTimer
	var ready []*fakeTimer
	for _, ft := range c.timers {
		if ft.stopped || ft.fired {
			continue
		}
		if !ft.deadline.After(target) {
			ft.fired = true
			ready = append(ready, ft)
		} else {
			remaining = append(remaining, ft)
		}
	}
	c.timers = remaining
	c.mu.Unlock()

	for _, ft := range ready {
		ft.ch <- target
	}
}

type testBus struct {
	mu     sync.Mutex
	events chan realtime.Event
	all    []realtime.Event
}

func newTestBus() *testBus {
	return &testBus{events: make(chan realtime.Event, 256)}
}

func (b *testBus) Broadcast(_ context.Context, evt realtime.Event) error {
	b.mu.Lock()
	b.all = append(b.all, evt)
	b.mu.Unlock()
	b.events <- evt
	return nil
}

func (b *testBus) SendToUser(_ context.Context, _ string, evt realtime.Event) error {
	b.mu.Lock()
	b.all = append(b.all, evt)
	b.mu.Unlock()
	return nil
}

func (b *testBus) waitFor(t *testing.T, wantType string) realtime.Event {
	t.Helper()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case evt := <-b.events:
			if evt.Type == wantType {
				return evt
			}
		case <-timeout:
			t.Fatalf("timed out waiting for event %q", wantType)
		}
	}
}

func setupEngineTest(t *testing.T, hashes []string, users []string) (*sqlite.Store, *Engine, *fakeClock, *testBus) {
	t.Helper()
	ctx := context.Background()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	termHash := fairness.NextChainHash(hashes[0])
	if err := st.ImportHashChain(ctx, domain.HashChainMeta{
		ChainID:         "chain_eng",
		SaltHex:         fairness.DefaultDemoSaltHex,
		TerminatingHash: termHash,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       time.Now().UTC(),
	}, hashes, false); err != nil {
		t.Fatalf("ImportHashChain: %v", err)
	}

	for _, uid := range users {
		if err := st.CreateUser(ctx, domain.User{ID: uid, Username: "user_" + uid, IsGuest: true}); err != nil {
			t.Fatalf("CreateUser(%s): %v", uid, err)
		}
		if _, err := st.ApplyEntry(ctx, ledger.Entry{
			UserID: uid, Kind: ledger.EntryDeposit, DeltaMinor: 100_000, Currency: domain.CurrencyUSD, RefID: "init_" + uid,
		}); err != nil {
			t.Fatalf("deposit(%s): %v", uid, err)
		}
	}

	clk := newFakeClock(time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC))
	bus := newTestBus()
	eng := New(st, bus, Config{
		WaitingDuration:   5 * time.Second,
		CrashedDuration:   3 * time.Second,
		HeartbeatInterval: 300 * time.Millisecond,
		Clock:             clk,
	})
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("eng.Start: %v", err)
	}
	t.Cleanup(func() { eng.Stop() })
	return st, eng, clk, bus
}

func assertNoSecretLeak(t *testing.T, label string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %s: %v", label, err)
	}
	s := string(raw)
	for _, forbidden := range []string{`"gameHash"`, `"crashPointX100"`, `"crashTimeMs"`} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("ZERO-LEAK VIOLATION in %s: found %s in %s", label, forbidden, s)
		}
	}
}

func assertReconciled(t *testing.T, st *sqlite.Store, users ...string) {
	t.Helper()
	for _, uid := range users {
		bal, sum, ok, err := st.ReconcileUserBalance(context.Background(), uid)
		if err != nil || !ok {
			t.Fatalf("ledger reconciliation failed for %s: bal=%d sum=%d ok=%v err=%v", uid, bal, sum, ok, err)
		}
	}
}

func assertEngineErrorCode(t *testing.T, err error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected EngineError %q, got nil", wantCode)
	}
	var engErr *EngineError
	if !errors.As(err, &engErr) {
		t.Fatalf("expected *EngineError %q, got %T (%v)", wantCode, err, err)
	}
	if engErr.Code != wantCode {
		t.Fatalf("expected error code %q, got %q (%v)", wantCode, engErr.Code, err)
	}
}

func TestLifecycleAndZeroLeak(t *testing.T) {
	ctx := context.Background()
	st, eng, clk, bus := setupEngineTest(t, []string{hashCrash280, hashCrash750}, []string{"u1"})

	waitEvt := bus.waitFor(t, "round:waiting")
	assertNoSecretLeak(t, "round:waiting", waitEvt.Payload)

	snapWait, err := eng.GetSnapshot(ctx, "u1")
	if err != nil {
		t.Fatalf("GetSnapshot waiting: %v", err)
	}
	assertNoSecretLeak(t, "snapshot(WAITING)", snapWait)

	// Transition WAITING -> RUNNING.
	clk.Advance(5 * time.Second)
	startEvt := bus.waitFor(t, "round:started")
	assertNoSecretLeak(t, "round:started", startEvt.Payload)

	snapRun, err := eng.GetSnapshot(ctx, "u1")
	if err != nil {
		t.Fatalf("GetSnapshot running: %v", err)
	}
	assertNoSecretLeak(t, "snapshot(RUNNING)", snapRun)

	// Trigger heartbeat and confirm zero leak.
	clk.Advance(300 * time.Millisecond)
	hbEvt := bus.waitFor(t, "round:heartbeat")
	assertNoSecretLeak(t, "round:heartbeat", hbEvt.Payload)

	// Advance past crashTimeMs for 2.80x.
	crashTimeMs := fairness.ElapsedMsForMultiplier(280)
	clk.Advance(time.Duration(crashTimeMs) * time.Millisecond)
	crashEvt := bus.waitFor(t, "round:crashed")
	payloadMap := crashEvt.Payload.(map[string]any)
	if payloadMap["crashPointX100"] != int64(280) || payloadMap["gameHash"] != hashCrash280 {
		t.Fatalf("unexpected crash payload: %+v", payloadMap)
	}

	// Transition CRASHED -> next WAITING.
	clk.Advance(3 * time.Second)
	nextWait := bus.waitFor(t, "round:waiting")
	nextMap := nextWait.Payload.(map[string]any)
	if nextMap["roundId"] != int64(2) || nextMap["previousGameHash"] != hashCrash280 {
		t.Fatalf("unexpected round 2 waiting payload: %+v", nextMap)
	}

	assertReconciled(t, st, "u1")
}

func TestDoubleCashoutConcurrency(t *testing.T) {
	ctx := context.Background()
	st, eng, clk, bus := setupEngineTest(t, []string{hashCrash280}, []string{"u1"})
	bus.waitFor(t, "round:waiting")

	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000}); err != nil {
		t.Fatalf("PlaceBet: %v", err)
	}

	clk.Advance(5 * time.Second)
	bus.waitFor(t, "round:started")

	// Advance to 5,000ms (approx 1.34x, well below 2.80x crash).
	clk.Advance(5 * time.Second)

	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, already := 0, 0
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := eng.Cashout(ctx, CashoutRequest{UserID: "u1", RoundID: 1})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else {
				var ee *EngineError
				if errors.As(err, &ee) && ee.Code == CodeAlreadyCashedOut {
					already++
				} else {
					t.Errorf("unexpected error: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	if wins != 1 || already != 19 {
		t.Fatalf("expected 1 win and 19 ALREADY_CASHED_OUT, got wins=%d already=%d", wins, already)
	}
	assertReconciled(t, st, "u1")
}

func TestManualVsAutoCashoutRace(t *testing.T) {
	ctx := context.Background()
	autoTarget := int64(200) // 2.00x at 11553ms
	tAuto := fairness.ElapsedMsForMultiplier(autoTarget)

	t.Run("ManualBeforeAuto", func(t *testing.T) {
		st, eng, clk, bus := setupEngineTest(t, []string{hashCrash280}, []string{"u1"})
		bus.waitFor(t, "round:waiting")
		if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000, AutoCashoutX100: &autoTarget}); err != nil {
			t.Fatalf("PlaceBet: %v", err)
		}
		clk.Advance(5 * time.Second)
		bus.waitFor(t, "round:started")

		clk.Advance(5 * time.Second)
		res, err := eng.Cashout(ctx, CashoutRequest{UserID: "u1", RoundID: 1})
		if err != nil {
			t.Fatalf("manual cashout before auto failed: %v", err)
		}
		if res.Auto || res.CashoutX100 != fairness.MultiplierAtElapsedMs(5000) {
			t.Fatalf("unexpected manual cashout result: %+v", res)
		}
		assertReconciled(t, st, "u1")
	})

	t.Run("ManualAtAutoTimestamp", func(t *testing.T) {
		st, eng, clk, bus := setupEngineTest(t, []string{hashCrash280}, []string{"u1"})
		bus.waitFor(t, "round:waiting")
		if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000, AutoCashoutX100: &autoTarget}); err != nil {
			t.Fatalf("PlaceBet: %v", err)
		}
		clk.Advance(5 * time.Second)
		bus.waitFor(t, "round:started")

		// Advance clock without firing autoTimer yet, simulating simultaneous manual cashout at exact t_auto.
		startMono := clk.Now()
		_, err := eng.cashoutAt(ctx, CashoutRequest{UserID: "u1", RoundID: 1}, startMono.Add(time.Duration(tAuto)*time.Millisecond))
		assertEngineErrorCode(t, err, CodeAlreadyCashedOut)

		evt := bus.waitFor(t, "bet:cashed_out")
		m := evt.Payload.(map[string]any)
		if m["cashoutX100"] != autoTarget || m["auto"] != true {
			t.Fatalf("expected auto cashout at %d, got %+v", autoTarget, m)
		}
		assertReconciled(t, st, "u1")
	})
}

func TestCashoutAfterCrashTimeRejected(t *testing.T) {
	ctx := context.Background()
	st, eng, clk, bus := setupEngineTest(t, []string{hashCrash143}, []string{"u1"})
	bus.waitFor(t, "round:waiting")

	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000}); err != nil {
		t.Fatalf("PlaceBet: %v", err)
	}
	clk.Advance(5 * time.Second)
	bus.waitFor(t, "round:started")
	startMono := clk.Now()

	crashTimeMs := fairness.ElapsedMsForMultiplier(143)
	// Submit manual cashout at exact crashTimeMs BEFORE crashTimer fires.
	_, err := eng.cashoutAt(ctx, CashoutRequest{UserID: "u1", RoundID: 1}, startMono.Add(time.Duration(crashTimeMs)*time.Millisecond))
	assertEngineErrorCode(t, err, CodeRoundAlreadyCrashed)

	// Now let crashTimer fire and confirm bet is BUSTED and balance is 99,000.
	clk.Advance(time.Duration(crashTimeMs) * time.Millisecond)
	bus.waitFor(t, "round:crashed")
	bal, err := st.GetBalance(ctx, "u1")
	if err != nil || bal != 99_000 {
		t.Fatalf("expected busted balance 99000, got %d err=%v", bal, err)
	}
	assertReconciled(t, st, "u1")
}

func TestInstantBustAndExactBoundaryAutoCashout(t *testing.T) {
	ctx := context.Background()

	t.Run("InstantBust100x", func(t *testing.T) {
		st, eng, clk, bus := setupEngineTest(t, []string{hashInstantBust100}, []string{"u1", "u2"})
		bus.waitFor(t, "round:waiting")
		auto101 := int64(101)
		if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000, AutoCashoutX100: &auto101}); err != nil {
			t.Fatalf("u1 PlaceBet: %v", err)
		}
		if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u2", RoundID: 1, AmountMinor: 2_000}); err != nil {
			t.Fatalf("u2 PlaceBet: %v", err)
		}

		clk.Advance(5 * time.Second)
		bus.waitFor(t, "round:started")
		bus.waitFor(t, "round:crashed")

		_, err := eng.Cashout(ctx, CashoutRequest{UserID: "u2", RoundID: 1})
		assertEngineErrorCode(t, err, CodeRoundAlreadyCrashed)

		b1, _ := st.GetBalance(ctx, "u1")
		b2, _ := st.GetBalance(ctx, "u2")
		if b1 != 99_000 || b2 != 98_000 {
			t.Fatalf("expected busted balances 99000/98000, got %d/%d", b1, b2)
		}
		assertReconciled(t, st, "u1", "u2")
	})

	t.Run("ExactBoundaryAutoCashout143", func(t *testing.T) {
		st, eng, clk, bus := setupEngineTest(t, []string{hashCrash143}, []string{"u1"})
		bus.waitFor(t, "round:waiting")
		auto143 := int64(143)
		if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000, AutoCashoutX100: &auto143}); err != nil {
			t.Fatalf("u1 PlaceBet: %v", err)
		}

		clk.Advance(5 * time.Second)
		bus.waitFor(t, "round:started")
		clk.Advance(time.Duration(fairness.ElapsedMsForMultiplier(143)) * time.Millisecond)

		coEvt := bus.waitFor(t, "bet:cashed_out")
		bus.waitFor(t, "round:crashed")

		m := coEvt.Payload.(map[string]any)
		if m["cashoutX100"] != int64(143) || m["payoutMinor"] != int64(1430) || m["auto"] != true {
			t.Fatalf("unexpected exact boundary auto-cashout: %+v", m)
		}
		b1, _ := st.GetBalance(ctx, "u1")
		if b1 != 100_430 {
			t.Fatalf("expected balance 100430, got %d", b1)
		}
		assertReconciled(t, st, "u1")
	})
}

func TestQueuedBetCancelAndPromotion(t *testing.T) {
	ctx := context.Background()
	st, eng, clk, bus := setupEngineTest(t, []string{hashCrash280, hashCrash750}, []string{"u1", "u2"})
	bus.waitFor(t, "round:waiting")

	// u1 places bet in round 1 and cancels during WAITING.
	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000}); err != nil {
		t.Fatalf("u1 PlaceBet: %v", err)
	}
	cancelRes, err := eng.CancelBet(ctx, CancelBetRequest{UserID: "u1", RoundID: 1})
	if err != nil || cancelRes.RefundedMinor != 1_000 || cancelRes.BalanceMinor != 100_000 {
		t.Fatalf("u1 CancelBet waiting failed: %+v err=%v", cancelRes, err)
	}

	// u1 re-places bet for round 1.
	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u1", RoundID: 1, AmountMinor: 1_000}); err != nil {
		t.Fatalf("u1 re-PlaceBet: %v", err)
	}

	// Move to RUNNING.
	clk.Advance(5 * time.Second)
	bus.waitFor(t, "round:started")

	// Cancelling active bet during RUNNING must fail with BETTING_CLOSED.
	_, err = eng.CancelBet(ctx, CancelBetRequest{UserID: "u1", RoundID: 1})
	assertEngineErrorCode(t, err, CodeBettingClosed)

	// u2 queues for next round and cancels -> refunded.
	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u2", RoundID: 1, AmountMinor: 2_000, QueueIfRunning: true}); err != nil {
		t.Fatalf("u2 queue bet: %v", err)
	}
	if _, err := eng.CancelBet(ctx, CancelBetRequest{UserID: "u2"}); err != nil {
		t.Fatalf("u2 cancel queued bet: %v", err)
	}

	// u2 queues again -> should be promoted automatically into round 2 WAITING.
	if _, err := eng.PlaceBet(ctx, PlaceBetRequest{UserID: "u2", RoundID: 1, AmountMinor: 3_000, QueueIfRunning: true}); err != nil {
		t.Fatalf("u2 re-queue bet: %v", err)
	}

	// Crash round 1 and roll over to round 2 WAITING.
	clk.Advance(time.Duration(fairness.ElapsedMsForMultiplier(280)) * time.Millisecond)
	bus.waitFor(t, "round:crashed")
	clk.Advance(3 * time.Second)
	bus.waitFor(t, "round:waiting")

	snap2, err := eng.GetSnapshot(ctx, "u2")
	if err != nil {
		t.Fatalf("GetSnapshot round 2: %v", err)
	}
	if snap2.Round == nil || snap2.Round.RoundID != 2 || snap2.MyBet == nil || snap2.MyBet.Status != domain.BetActive || snap2.MyBet.AmountMinor != 3_000 {
		t.Fatalf("expected u2 queued bet promoted to round 2 ACTIVE, got snap=%+v", snap2)
	}
	if snap2.MyQueuedBet != nil {
		t.Fatalf("expected no remaining queued bet after promotion, got %+v", snap2.MyQueuedBet)
	}

	assertReconciled(t, st, "u1", "u2")
}
