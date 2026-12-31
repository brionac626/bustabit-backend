package engine

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/realtime"
)

// CashoutHookEvent summarizes a settled cashout for async listeners (e.g., big-win chat announcements).
type CashoutHookEvent struct {
	RoundID     int64
	UserID      string
	Username    string
	IsBot       bool
	CashoutX100 int64
	PayoutMinor int64
	ProfitMinor int64
	Auto        bool
}

// Config configures authoritative game engine timings and wager limits.
type Config struct {
	WaitingDuration   time.Duration
	CrashedDuration   time.Duration
	HeartbeatInterval time.Duration
	MinBetMinor       int64
	MaxBetMinor       int64
	HistoryLimit      int
	CommandBufferSize int
	Clock             Clock
	Logger            *slog.Logger
	OnRoundWaiting    func(roundID int64, waitingDuration time.Duration)
	OnCashout         func(evt CashoutHookEvent)
}

func (c Config) withDefaults() Config {
	if c.WaitingDuration <= 0 {
		c.WaitingDuration = 5 * time.Second
	}
	if c.CrashedDuration <= 0 {
		c.CrashedDuration = 3 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 300 * time.Millisecond
	}
	if c.MinBetMinor <= 0 {
		c.MinBetMinor = 100
	}
	if c.MaxBetMinor <= 0 {
		c.MaxBetMinor = 100_000_00
	}
	if c.HistoryLimit <= 0 {
		c.HistoryLimit = 30
	}
	if c.CommandBufferSize <= 0 {
		c.CommandBufferSize = 512
	}
	if c.Clock == nil {
		c.Clock = RealClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// PlaceBetRequest requests a wager for the current WAITING round or queued for next round.
type PlaceBetRequest struct {
	UserID          string
	RoundID         int64
	AmountMinor     int64
	AutoCashoutX100 *int64
	QueueIfRunning  bool
}

// PlaceBetResult reports the persisted bet and updated user balance.
type PlaceBetResult struct {
	Bet          MyBetPublic
	BalanceMinor int64
}

// CancelBetRequest requests cancellation of an active WAITING or QUEUED bet.
type CancelBetRequest struct {
	UserID  string
	RoundID int64
}

// CancelBetResult reports cancellation and refunded balance.
type CancelBetResult struct {
	BetID         string
	RoundID       *int64
	RefundedMinor int64
	BalanceMinor  int64
}

// CashoutRequest requests manual cashout for the player's current round bet.
type CashoutRequest struct {
	UserID  string
	RoundID int64
}

// CashoutResult reports the settled cashout outcome and updated balance.
type CashoutResult struct {
	BetID        string
	RoundID      int64
	CashoutX100  int64
	PayoutMinor  int64
	ProfitMinor  int64
	Auto         bool
	BalanceMinor int64
}

type autoEntry struct {
	userID          string
	betID           string
	autoCashoutX100 int64
	targetElapsedMs int64
}

type activeRound struct {
	domain.RoundRecord
	terminatingHash string
	startedMono     time.Time
	autoQueue       []autoEntry
	autoIdx         int
}

type cmdKind int

const (
	cmdPlaceBet cmdKind = iota + 1
	cmdCancelBet
	cmdCashout
	cmdSnapshot
)

type command struct {
	kind     cmdKind
	ctx      context.Context
	recvTime time.Time

	placeReq    PlaceBetRequest
	cancelReq   CancelBetRequest
	cashoutReq  CashoutRequest
	snapshotUID string

	reply chan commandReply
}

type commandReply struct {
	placeRes    PlaceBetResult
	cancelRes   CancelBetResult
	cashoutRes  CashoutResult
	snapshotRes SnapshotDTO
	err         error
}

// Engine is a single-writer authoritative crash game state machine.
// All mutable round/bet state is owned exclusively by the loop goroutine.
type Engine struct {
	cfg   Config
	repo  Repository
	bus   realtime.EventBus
	clock Clock
	log   *slog.Logger

	cmdCh    chan command
	stopCh   chan struct{}
	doneCh   chan struct{}
	stopOnce sync.Once
	started  bool
	startMu  sync.Mutex

	// Loop-owned mutable state (single writer).
	round           *activeRound
	activeBets      map[string]*domain.BetRecord
	queuedBets      map[string]*domain.BetRecord
	waitingTimer    Timer
	waitingCh       <-chan time.Time
	waitingRoundID  int64
	autoTimer       Timer
	autoCh          <-chan time.Time
	autoRoundID     int64
	crashTimer      Timer
	crashCh         <-chan time.Time
	crashRoundID    int64
	heartbeatTimer  Timer
	heartbeatCh     <-chan time.Time
	heartbeatRound  int64
	crashedTimer    Timer
	crashedCh       <-chan time.Time
	crashedRoundID  int64
}

// New constructs a new Game Engine using the provided repository, event bus, and config.
func New(repo Repository, bus realtime.EventBus, cfg Config) *Engine {
	c := cfg.withDefaults()
	if bus == nil {
		bus = realtime.NopEventBus{}
	}
	return &Engine{
		cfg:        c,
		repo:       repo,
		bus:        bus,
		clock:      c.Clock,
		log:        c.Logger,
		cmdCh:      make(chan command, c.CommandBufferSize),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		activeBets: make(map[string]*domain.BetRecord),
		queuedBets: make(map[string]*domain.BetRecord),
	}
}

// Start restores queued bets, opens the initial WAITING round, and launches the single-writer loop.
func (e *Engine) Start(ctx context.Context) error {
	e.startMu.Lock()
	defer e.startMu.Unlock()
	if e.started {
		return nil
	}

	queued, err := e.repo.ListQueuedBets(ctx)
	if err != nil {
		return err
	}
	for i := range queued {
		b := queued[i]
		e.queuedBets[b.UserID] = &b
	}

	if err := e.startNextWaitingRound(ctx); err != nil {
		return err
	}

	e.started = true
	go e.loop()
	return nil
}

// Stop gracefully halts the engine loop and cancels all pending timers.
func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	e.startMu.Lock()
	wasStarted := e.started
	e.startMu.Unlock()
	if wasStarted {
		<-e.doneCh
	}
}

// PlaceBet submits a bet placement command to the single-writer loop.
func (e *Engine) PlaceBet(ctx context.Context, req PlaceBetRequest) (PlaceBetResult, error) {
	reply, err := e.sendCommand(ctx, command{
		kind:     cmdPlaceBet,
		ctx:      ctx,
		recvTime: e.clock.Now(),
		placeReq: req,
		reply:    make(chan commandReply, 1),
	})
	if err != nil {
		return PlaceBetResult{}, err
	}
	return reply.placeRes, reply.err
}

// CancelBet submits a bet cancellation command to the single-writer loop.
func (e *Engine) CancelBet(ctx context.Context, req CancelBetRequest) (CancelBetResult, error) {
	reply, err := e.sendCommand(ctx, command{
		kind:      cmdCancelBet,
		ctx:       ctx,
		recvTime:  e.clock.Now(),
		cancelReq: req,
		reply:     make(chan commandReply, 1),
	})
	if err != nil {
		return CancelBetResult{}, err
	}
	return reply.cancelRes, reply.err
}

// Cashout captures the monotonic receive timestamp immediately and submits a cashout command.
func (e *Engine) Cashout(ctx context.Context, req CashoutRequest) (CashoutResult, error) {
	return e.cashoutAt(ctx, req, e.clock.Now())
}

func (e *Engine) cashoutAt(ctx context.Context, req CashoutRequest, recvTime time.Time) (CashoutResult, error) {
	reply, err := e.sendCommand(ctx, command{
		kind:       cmdCashout,
		ctx:        ctx,
		recvTime:   recvTime,
		cashoutReq: req,
		reply:      make(chan commandReply, 1),
	})
	if err != nil {
		return CashoutResult{}, err
	}
	return reply.cashoutRes, reply.err
}

// GetSnapshot returns a zero-leak authoritative snapshot for connect/reconnect or HTTP reads.
func (e *Engine) GetSnapshot(ctx context.Context, userID string) (SnapshotDTO, error) {
	reply, err := e.sendCommand(ctx, command{
		kind:        cmdSnapshot,
		ctx:         ctx,
		recvTime:    e.clock.Now(),
		snapshotUID: userID,
		reply:       make(chan commandReply, 1),
	})
	if err != nil {
		return SnapshotDTO{}, err
	}
	return reply.snapshotRes, reply.err
}

func (e *Engine) sendCommand(ctx context.Context, cmd command) (commandReply, error) {
	select {
	case <-e.stopCh:
		return commandReply{}, newError(CodeEngineStopped, "game engine is stopped", nil)
	case e.cmdCh <- cmd:
	case <-ctx.Done():
		return commandReply{}, ctx.Err()
	}

	select {
	case res := <-cmd.reply:
		return res, nil
	case <-e.stopCh:
		return commandReply{}, newError(CodeEngineStopped, "game engine is stopped", nil)
	case <-ctx.Done():
		return commandReply{}, ctx.Err()
	}
}

func (e *Engine) loop() {
	defer func() {
		e.stopAllTimers()
		close(e.doneCh)
	}()

	for {
		select {
		case <-e.stopCh:
			return

		case cmd := <-e.cmdCh:
			e.handleCommand(cmd)

		case <-e.waitingCh:
			rid := e.waitingRoundID
			e.stopWaitingTimer()
			if e.round != nil && e.round.RoundID == rid && e.round.State == domain.RoundWaiting {
				if err := e.startRunningPhase(context.Background()); err != nil {
					e.log.Error("transition WAITING->RUNNING failed", "round_id", rid, "error", err)
				}
			}

		case <-e.autoCh:
			rid := e.autoRoundID
			e.stopAutoTimer()
			if e.round != nil && e.round.RoundID == rid && e.round.State == domain.RoundRunning {
				elapsed := e.elapsedMs(e.clock.Now())
				if elapsed > e.round.CrashTimeMs {
					elapsed = e.round.CrashTimeMs
				}
				e.settleDueAutoCashouts(context.Background(), elapsed)
				e.armAutoTimer()
			}

		case <-e.heartbeatCh:
			rid := e.heartbeatRound
			e.stopHeartbeatTimer()
			if e.round != nil && e.round.RoundID == rid && e.round.State == domain.RoundRunning {
				now := e.clock.Now()
				e.armHeartbeatTimer()
				e.emitBroadcast(context.Background(), "round:heartbeat", map[string]any{
					"roundId":     e.round.RoundID,
					"serverNowMs": now.UnixMilli(),
					"elapsedMs":   e.elapsedMs(now),
				})
			}

		case <-e.crashCh:
			rid := e.crashRoundID
			e.stopCrashTimer()
			if e.round != nil && e.round.RoundID == rid && e.round.State == domain.RoundRunning {
				if err := e.crashCurrentRound(context.Background()); err != nil {
					e.log.Error("transition RUNNING->CRASHED failed", "round_id", rid, "error", err)
				}
			}

		case <-e.crashedCh:
			rid := e.crashedRoundID
			e.stopCrashedTimer()
			if e.round != nil && e.round.RoundID == rid && e.round.State == domain.RoundCrashed {
				if err := e.startNextWaitingRound(context.Background()); err != nil {
					e.log.Error("transition CRASHED->WAITING failed", "error", err)
				}
			}
		}
	}
}

func (e *Engine) handleCommand(cmd command) {
	ctx := cmd.ctx
	if ctx == nil {
		ctx = context.Background()
	}

	var reply commandReply
	switch cmd.kind {
	case cmdPlaceBet:
		reply.placeRes, reply.err = e.handlePlaceBet(ctx, cmd.placeReq)
	case cmdCancelBet:
		reply.cancelRes, reply.err = e.handleCancelBet(ctx, cmd.cancelReq)
	case cmdCashout:
		reply.cashoutRes, reply.err = e.handleCashout(ctx, cmd.cashoutReq, cmd.recvTime)
	case cmdSnapshot:
		reply.snapshotRes, reply.err = e.handleSnapshot(ctx, cmd.snapshotUID)
	}
	cmd.reply <- reply
}

func (e *Engine) startNextWaitingRound(ctx context.Context) error {
	e.stopAllTimers()

	seed, err := e.repo.ConsumeNextChainHash(ctx)
	if err != nil {
		if errors.Is(err, domain.ErrChainExhausted) {
			return newError(CodeChainExhausted, "no unused hashes left in chain", err)
		}
		return err
	}

	crashPointX100, err := fairness.ComputeCrashPointX100(seed.GameHash, seed.SaltHex, seed.HouseEdgePct, seed.MaxCapX100)
	if err != nil {
		return err
	}
	crashTimeMs := fairness.ElapsedMsForMultiplier(crashPointX100)

	now := e.clock.Now().UTC()
	startsMs := now.UnixMilli()
	endsMs := startsMs + e.cfg.WaitingDuration.Milliseconds()

	rec := domain.RoundRecord{
		RoundID:           seed.RoundID,
		ChainID:           seed.ChainID,
		RoundIndex:        seed.RoundIndex,
		State:             domain.RoundWaiting,
		GameHash:          seed.GameHash,
		PreviousGameHash:  seed.PreviousGameHash,
		SaltHex:           seed.SaltHex,
		CrashPointX100:    crashPointX100,
		CrashTimeMs:       crashTimeMs,
		BettingStartsAtMs: startsMs,
		BettingEndsAtMs:   endsMs,
		CreatedAt:         now,
		UpdatedAt:         now,
	}

	if err := e.repo.CreateRound(ctx, rec); err != nil {
		return err
	}

	e.round = &activeRound{
		RoundRecord:     rec,
		terminatingHash: seed.TerminatingHash,
	}
	e.activeBets = make(map[string]*domain.BetRecord)

	promoted, err := e.repo.PromoteQueuedBetsTx(ctx, rec.RoundID)
	if err != nil {
		return err
	}
	for i := range promoted {
		b := promoted[i]
		e.activeBets[b.UserID] = &b
		delete(e.queuedBets, b.UserID)
		e.round.BetCount++
		e.round.TotalWageredMinor += b.AmountMinor
	}

	e.waitingRoundID = rec.RoundID
	e.waitingTimer = e.clock.NewTimer(e.cfg.WaitingDuration)
	e.waitingCh = e.waitingTimer.C()

	e.emitBroadcast(ctx, "round:waiting", map[string]any{
		"roundId":           rec.RoundID,
		"bettingStartsAtMs": rec.BettingStartsAtMs,
		"bettingEndsAtMs":   rec.BettingEndsAtMs,
		"previousGameHash":  rec.PreviousGameHash,
		"terminatingHash":   seed.TerminatingHash,
	})
	for i := range promoted {
		e.emitBroadcast(ctx, "bet:placed", betPublicFromRecord(promoted[i]))
	}
	if e.cfg.OnRoundWaiting != nil {
		go e.cfg.OnRoundWaiting(rec.RoundID, e.cfg.WaitingDuration)
	}
	return nil
}

func (e *Engine) startRunningPhase(ctx context.Context) error {
	if e.round == nil || e.round.State != domain.RoundWaiting {
		return nil
	}

	startedMono := e.clock.Now()
	startedMs := startedMono.UTC().UnixMilli()
	if err := e.repo.UpdateRoundStarted(ctx, e.round.RoundID, startedMs, e.round.BetCount, e.round.TotalWageredMinor); err != nil {
		return err
	}

	e.round.State = domain.RoundRunning
	e.round.StartedAtMs = &startedMs
	e.round.startedMono = startedMono

	// Instant bust (1.00x): emit round:started then transition immediately to CRASHED with zero winning auto-cashouts.
	if e.round.CrashPointX100 <= 100 || e.round.CrashTimeMs <= 0 {
		e.emitBroadcast(ctx, "round:started", map[string]any{
			"roundId":           e.round.RoundID,
			"startedAtMs":       startedMs,
			"betCount":          e.round.BetCount,
			"totalWageredMinor": e.round.TotalWageredMinor,
		})
		return e.crashCurrentRound(ctx)
	}

	// Build sorted queue of auto-cashouts that are guaranteed to win before or at crashPointX100.
	e.round.autoQueue = e.round.autoQueue[:0]
	e.round.autoIdx = 0
	for _, b := range e.activeBets {
		if b.Status == domain.BetActive && b.AutoCashoutX100 != nil &&
			*b.AutoCashoutX100 >= 101 && *b.AutoCashoutX100 <= e.round.CrashPointX100 {
			e.round.autoQueue = append(e.round.autoQueue, autoEntry{
				userID:          b.UserID,
				betID:           b.BetID,
				autoCashoutX100: *b.AutoCashoutX100,
				targetElapsedMs: fairness.ElapsedMsForMultiplier(*b.AutoCashoutX100),
			})
		}
	}
	sort.Slice(e.round.autoQueue, func(i, j int) bool {
		if e.round.autoQueue[i].targetElapsedMs == e.round.autoQueue[j].targetElapsedMs {
			return e.round.autoQueue[i].betID < e.round.autoQueue[j].betID
		}
		return e.round.autoQueue[i].targetElapsedMs < e.round.autoQueue[j].targetElapsedMs
	})

	e.crashRoundID = e.round.RoundID
	e.crashTimer = e.clock.NewTimer(time.Duration(e.round.CrashTimeMs) * time.Millisecond)
	e.crashCh = e.crashTimer.C()

	e.armAutoTimer()
	e.armHeartbeatTimer()

	e.emitBroadcast(ctx, "round:started", map[string]any{
		"roundId":           e.round.RoundID,
		"startedAtMs":       startedMs,
		"betCount":          e.round.BetCount,
		"totalWageredMinor": e.round.TotalWageredMinor,
	})
	return nil
}

func (e *Engine) crashCurrentRound(ctx context.Context) error {
	if e.round == nil || e.round.State == domain.RoundCrashed {
		return nil
	}
	e.stopAutoTimer()
	e.stopCrashTimer()
	e.stopHeartbeatTimer()

	// Settle any remaining winning auto-cashouts (including exact boundary autoCashoutX100 == crashPointX100).
	if e.round.CrashPointX100 > 100 {
		e.settleDueAutoCashouts(ctx, e.round.CrashTimeMs)
	}

	if _, err := e.repo.BustRemainingBetsTx(ctx, e.round.RoundID); err != nil {
		return err
	}
	for _, b := range e.activeBets {
		if b.Status == domain.BetActive {
			b.Status = domain.BetBusted
		}
	}

	crashedMs := e.clock.Now().UTC().UnixMilli()
	if err := e.repo.UpdateRoundCrashed(ctx, e.round.RoundID, crashedMs); err != nil {
		return err
	}
	e.round.State = domain.RoundCrashed
	e.round.CrashedAtMs = &crashedMs

	e.crashedRoundID = e.round.RoundID
	e.crashedTimer = e.clock.NewTimer(e.cfg.CrashedDuration)
	e.crashedCh = e.crashedTimer.C()

	e.emitBroadcast(ctx, "round:crashed", map[string]any{
		"roundId":        e.round.RoundID,
		"crashPointX100": e.round.CrashPointX100,
		"gameHash":       e.round.GameHash,
		"crashedAtMs":    crashedMs,
	})
	return nil
}

func (e *Engine) settleDueAutoCashouts(ctx context.Context, maxElapsedMs int64) {
	if e.round == nil {
		return
	}
	for e.round.autoIdx < len(e.round.autoQueue) {
		entry := e.round.autoQueue[e.round.autoIdx]
		if entry.targetElapsedMs > maxElapsedMs {
			break
		}
		e.round.autoIdx++

		b := e.activeBets[entry.userID]
		if b == nil || b.BetID != entry.betID || b.Status != domain.BetActive {
			continue
		}
		if _, err := e.settleBetCashout(ctx, b, entry.autoCashoutX100, true); err != nil {
			e.log.Error("auto cashout settlement failed", "bet_id", b.BetID, "error", err)
		}
	}
}

func (e *Engine) settleBetCashout(ctx context.Context, b *domain.BetRecord, multX100 int64, isAuto bool) (CashoutResult, error) {
	payoutMinor, profitMinor, err := domain.CalculatePayoutMinor(b.AmountMinor, multX100)
	if err != nil {
		return CashoutResult{}, err
	}
	balanceAfter, err := e.repo.CashoutBetTx(ctx, b.BetID, b.UserID, multX100, payoutMinor, profitMinor, isAuto)
	if err != nil {
		if errors.Is(err, domain.ErrAlreadySettled) {
			return CashoutResult{}, newError(CodeAlreadyCashedOut, "bet has already been cashed out", err)
		}
		return CashoutResult{}, err
	}

	b.Status = domain.BetCashedOut
	cp := multX100
	b.CashoutX100 = &cp
	b.PayoutMinor = payoutMinor
	b.ProfitMinor = profitMinor
	b.IsAutoCashout = isAuto

	res := CashoutResult{
		BetID:        b.BetID,
		RoundID:      e.round.RoundID,
		CashoutX100:  multX100,
		PayoutMinor:  payoutMinor,
		ProfitMinor:  profitMinor,
		Auto:         isAuto,
		BalanceMinor: balanceAfter,
	}

	e.emitBroadcast(ctx, "bet:cashed_out", map[string]any{
		"betId":       b.BetID,
		"roundId":     e.round.RoundID,
		"userId":      b.UserID,
		"username":    b.Username,
		"isBot":       b.IsBot,
		"cashoutX100": multX100,
		"payoutMinor": payoutMinor,
		"profitMinor": profitMinor,
		"auto":        isAuto,
	})
	e.emitBalanceUpdated(ctx, b.UserID, balanceAfter, string(ledger.EntryBetWin), b.BetID)
	if e.cfg.OnCashout != nil {
		go e.cfg.OnCashout(CashoutHookEvent{
			RoundID:     e.round.RoundID,
			UserID:      b.UserID,
			Username:    b.Username,
			IsBot:       b.IsBot,
			CashoutX100: multX100,
			PayoutMinor: payoutMinor,
			ProfitMinor: profitMinor,
			Auto:        isAuto,
		})
	}
	return res, nil
}

func (e *Engine) handlePlaceBet(ctx context.Context, req PlaceBetRequest) (PlaceBetResult, error) {
	if req.UserID == "" {
		return PlaceBetResult{}, newError(CodeValidationError, "userId is required", nil)
	}
	if req.AmountMinor < e.cfg.MinBetMinor || req.AmountMinor > e.cfg.MaxBetMinor {
		return PlaceBetResult{}, newError(CodeValidationError, "amountMinor is outside allowed wager limits", nil)
	}
	if req.AutoCashoutX100 != nil && (*req.AutoCashoutX100 < 101 || *req.AutoCashoutX100 > fairness.DefaultMaxCapX100) {
		return PlaceBetResult{}, newError(CodeValidationError, "autoCashoutX100 must be between 101 and max cap", nil)
	}
	if e.round == nil {
		return PlaceBetResult{}, newError(CodeEngineStopped, "no active round available", nil)
	}

	user, err := e.repo.GetUser(ctx, req.UserID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return PlaceBetResult{}, newError(CodeValidationError, "user does not exist", err)
		}
		return PlaceBetResult{}, err
	}

	now := e.clock.Now().UTC()
	bet := domain.BetRecord{
		BetID:           "bet_" + uuid.NewString(),
		UserID:          user.ID,
		Username:        user.Username,
		IsBot:           user.IsBot,
		AmountMinor:     req.AmountMinor,
		AutoCashoutX100: copyInt64Ptr(req.AutoCashoutX100),
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	if e.round.State == domain.RoundWaiting {
		if req.RoundID != 0 && req.RoundID != e.round.RoundID {
			return PlaceBetResult{}, newError(CodeBettingClosed, "roundId does not match active WAITING round", nil)
		}
		if _, exists := e.activeBets[req.UserID]; exists {
			return PlaceBetResult{}, newError(CodeBetAlreadyExists, "player already has a bet in this round", nil)
		}
		rid := e.round.RoundID
		bet.RoundID = &rid
		bet.Status = domain.BetActive

		bal, err := e.repo.PlaceBetTx(ctx, bet)
		if err != nil {
			return PlaceBetResult{}, mapBetTxError(err)
		}
		betCopy := bet
		e.activeBets[bet.UserID] = &betCopy
		e.round.BetCount++
		e.round.TotalWageredMinor += bet.AmountMinor

		e.emitBroadcast(ctx, "bet:placed", betPublicFromRecord(betCopy))
		e.emitBalanceUpdated(ctx, bet.UserID, bal, string(ledger.EntryBetWager), bet.BetID)
		return PlaceBetResult{Bet: myBetPublicFromRecord(betCopy), BalanceMinor: bal}, nil
	}

	// RUNNING or CRASHED: only queue for next round when explicitly requested.
	if !req.QueueIfRunning {
		return PlaceBetResult{}, newError(CodeBettingClosed, "betting is closed for the current round", nil)
	}
	if _, exists := e.queuedBets[req.UserID]; exists {
		return PlaceBetResult{}, newError(CodeBetAlreadyExists, "player already has a queued bet for next round", nil)
	}
	bet.Status = domain.BetQueued
	bal, err := e.repo.PlaceQueuedBetTx(ctx, bet)
	if err != nil {
		return PlaceBetResult{}, mapBetTxError(err)
	}
	betCopy := bet
	e.queuedBets[bet.UserID] = &betCopy

	e.emitBroadcast(ctx, "bet:placed", betPublicFromRecord(betCopy))
	e.emitBalanceUpdated(ctx, bet.UserID, bal, string(ledger.EntryBetWager), bet.BetID)
	return PlaceBetResult{Bet: myBetPublicFromRecord(betCopy), BalanceMinor: bal}, nil
}

func (e *Engine) handleCancelBet(ctx context.Context, req CancelBetRequest) (CancelBetResult, error) {
	if req.UserID == "" {
		return CancelBetResult{}, newError(CodeValidationError, "userId is required", nil)
	}

	// If currently WAITING and user has an active bet in this round, cancel it.
	if e.round != nil && e.round.State == domain.RoundWaiting {
		if b, ok := e.activeBets[req.UserID]; ok && b.Status == domain.BetActive {
			if req.RoundID == 0 || req.RoundID == e.round.RoundID {
				bal, err := e.repo.CancelBetTx(ctx, b.BetID, b.UserID, b.AmountMinor)
				if err != nil {
					if errors.Is(err, domain.ErrAlreadySettled) {
						return CancelBetResult{}, newError(CodeBettingClosed, "bet can no longer be cancelled", err)
					}
					return CancelBetResult{}, err
				}
				delete(e.activeBets, req.UserID)
				e.round.BetCount--
				e.round.TotalWageredMinor -= b.AmountMinor
				if e.round.BetCount < 0 {
					e.round.BetCount = 0
				}
				if e.round.TotalWageredMinor < 0 {
					e.round.TotalWageredMinor = 0
				}

				rid := copyInt64Ptr(b.RoundID)
				e.emitBroadcast(ctx, "bet:cancelled", map[string]any{
					"betId":         b.BetID,
					"roundId":       rid,
					"userId":        b.UserID,
					"refundedMinor": b.AmountMinor,
				})
				e.emitBalanceUpdated(ctx, b.UserID, bal, string(ledger.EntryBetCancelRefund), b.BetID)
				return CancelBetResult{BetID: b.BetID, RoundID: rid, RefundedMinor: b.AmountMinor, BalanceMinor: bal}, nil
			}
		}
	}

	// Otherwise, check if the player has a queued bet to cancel (even during RUNNING/CRASHED).
	if qb, ok := e.queuedBets[req.UserID]; ok && qb.Status == domain.BetQueued {
		bal, err := e.repo.CancelBetTx(ctx, qb.BetID, qb.UserID, qb.AmountMinor)
		if err != nil {
			if errors.Is(err, domain.ErrAlreadySettled) {
				return CancelBetResult{}, newError(CodeBettingClosed, "queued bet can no longer be cancelled", err)
			}
			return CancelBetResult{}, err
		}
		delete(e.queuedBets, req.UserID)
		e.emitBroadcast(ctx, "bet:cancelled", map[string]any{
			"betId":         qb.BetID,
			"roundId":       nil,
			"userId":        qb.UserID,
			"refundedMinor": qb.AmountMinor,
		})
		e.emitBalanceUpdated(ctx, qb.UserID, bal, string(ledger.EntryBetCancelRefund), qb.BetID)
		return CancelBetResult{BetID: qb.BetID, RoundID: nil, RefundedMinor: qb.AmountMinor, BalanceMinor: bal}, nil
	}

	if e.round != nil && e.round.State == domain.RoundRunning {
		if b, ok := e.activeBets[req.UserID]; ok && b.Status == domain.BetActive {
			return CancelBetResult{}, newError(CodeBettingClosed, "cannot cancel active bet while round is RUNNING", nil)
		}
	}
	return CancelBetResult{}, newError(CodeBetNotFound, "no cancellable bet found", nil)
}

func (e *Engine) handleCashout(ctx context.Context, req CashoutRequest, recvTime time.Time) (CashoutResult, error) {
	if req.UserID == "" {
		return CashoutResult{}, newError(CodeValidationError, "userId is required", nil)
	}
	if e.round == nil {
		return CashoutResult{}, newError(CodeEngineStopped, "no active round", nil)
	}
	if req.RoundID != 0 && req.RoundID != e.round.RoundID {
		return CashoutResult{}, newError(CodeRoundAlreadyCrashed, "round is no longer active", nil)
	}

	b := e.activeBets[req.UserID]
	if b == nil {
		return CashoutResult{}, newError(CodeBetNotFound, "no bet found for player in current round", nil)
	}
	if b.Status == domain.BetCashedOut {
		return CashoutResult{}, newError(CodeAlreadyCashedOut, "bet has already been cashed out", nil)
	}
	if b.Status == domain.BetBusted {
		return CashoutResult{}, newError(CodeRoundAlreadyCrashed, "round has already crashed", nil)
	}
	if e.round.State == domain.RoundWaiting {
		return CashoutResult{}, newError(CodeBettingClosed, "round has not started yet", nil)
	}
	if e.round.State == domain.RoundCrashed {
		return CashoutResult{}, newError(CodeRoundAlreadyCrashed, "round has already crashed", nil)
	}

	elapsedMs := e.elapsedMs(recvTime)

	// Settle winning auto-cashouts due up to min(elapsedMs, crashTimeMs) first for deterministic race ordering.
	cutoffMs := elapsedMs
	if cutoffMs > e.round.CrashTimeMs {
		cutoffMs = e.round.CrashTimeMs
	}
	e.settleDueAutoCashouts(ctx, cutoffMs)

	if b.Status == domain.BetCashedOut {
		return CashoutResult{}, newError(CodeAlreadyCashedOut, "bet was already settled by auto-cashout", nil)
	}
	if e.round.CrashPointX100 <= 100 || elapsedMs >= e.round.CrashTimeMs {
		return CashoutResult{}, newError(CodeRoundAlreadyCrashed, "cashout arrived at or after crash point", nil)
	}

	multX100 := fairness.MultiplierAtElapsedMs(elapsedMs)
	if multX100 > e.round.CrashPointX100 {
		multX100 = e.round.CrashPointX100
	}
	isAuto := false
	if b.AutoCashoutX100 != nil && multX100 >= *b.AutoCashoutX100 {
		multX100 = *b.AutoCashoutX100
		isAuto = true
	}

	return e.settleBetCashout(ctx, b, multX100, isAuto)
}

func (e *Engine) handleSnapshot(ctx context.Context, userID string) (SnapshotDTO, error) {
	snap := SnapshotDTO{
		ServerNowMs:   e.clock.Now().UTC().UnixMilli(),
		ActiveBets:    make([]BetPublic, 0, len(e.activeBets)),
		RecentHistory: make([]HistoryItem, 0),
	}

	if e.round != nil {
		rp := RoundPublicFromRecord(e.round.RoundRecord, e.round.terminatingHash)
		snap.Round = &rp
	}

	for _, b := range e.activeBets {
		snap.ActiveBets = append(snap.ActiveBets, betPublicFromRecord(*b))
	}
	sort.Slice(snap.ActiveBets, func(i, j int) bool {
		return snap.ActiveBets[i].AmountMinor > snap.ActiveBets[j].AmountMinor
	})

	if userID != "" {
		if b, ok := e.activeBets[userID]; ok {
			mb := myBetPublicFromRecord(*b)
			snap.MyBet = &mb
		}
		if qb, ok := e.queuedBets[userID]; ok {
			mqb := myBetPublicFromRecord(*qb)
			snap.MyQueuedBet = &mqb
		}
		if bal, err := e.repo.GetBalance(ctx, userID); err == nil {
			snap.MyBalanceMinor = &bal
		}
	}

	history, err := e.repo.ListRecentCrashedRounds(ctx, e.cfg.HistoryLimit)
	if err != nil {
		return SnapshotDTO{}, err
	}
	for _, r := range history {
		snap.RecentHistory = append(snap.RecentHistory, HistoryItem{
			RoundID:        r.RoundID,
			CrashPointX100: r.CrashPointX100,
			GameHash:       r.GameHash,
		})
	}
	return snap, nil
}

func (e *Engine) elapsedMs(at time.Time) int64 {
	if e.round == nil || e.round.startedMono.IsZero() {
		return 0
	}
	ms := at.Sub(e.round.startedMono).Milliseconds()
	if ms < 0 {
		return 0
	}
	return ms
}

func (e *Engine) armAutoTimer() {
	e.stopAutoTimer()
	if e.round == nil || e.round.State != domain.RoundRunning {
		return
	}
	if e.round.autoIdx >= len(e.round.autoQueue) {
		return
	}
	nextTarget := e.round.autoQueue[e.round.autoIdx].targetElapsedMs
	waitMs := nextTarget - e.elapsedMs(e.clock.Now())
	if waitMs < 0 {
		waitMs = 0
	}
	e.autoRoundID = e.round.RoundID
	e.autoTimer = e.clock.NewTimer(time.Duration(waitMs) * time.Millisecond)
	e.autoCh = e.autoTimer.C()
}

func (e *Engine) armHeartbeatTimer() {
	e.stopHeartbeatTimer()
	if e.round == nil || e.round.State != domain.RoundRunning {
		return
	}
	e.heartbeatRound = e.round.RoundID
	e.heartbeatTimer = e.clock.NewTimer(e.cfg.HeartbeatInterval)
	e.heartbeatCh = e.heartbeatTimer.C()
}

func (e *Engine) stopWaitingTimer() {
	if e.waitingTimer != nil {
		e.waitingTimer.Stop()
		e.waitingTimer = nil
	}
	e.waitingCh = nil
}

func (e *Engine) stopAutoTimer() {
	if e.autoTimer != nil {
		e.autoTimer.Stop()
		e.autoTimer = nil
	}
	e.autoCh = nil
}

func (e *Engine) stopCrashTimer() {
	if e.crashTimer != nil {
		e.crashTimer.Stop()
		e.crashTimer = nil
	}
	e.crashCh = nil
}

func (e *Engine) stopHeartbeatTimer() {
	if e.heartbeatTimer != nil {
		e.heartbeatTimer.Stop()
		e.heartbeatTimer = nil
	}
	e.heartbeatCh = nil
}

func (e *Engine) stopCrashedTimer() {
	if e.crashedTimer != nil {
		e.crashedTimer.Stop()
		e.crashedTimer = nil
	}
	e.crashedCh = nil
}

func (e *Engine) stopAllTimers() {
	e.stopWaitingTimer()
	e.stopAutoTimer()
	e.stopCrashTimer()
	e.stopHeartbeatTimer()
	e.stopCrashedTimer()
}

func (e *Engine) emitBroadcast(ctx context.Context, evtType string, payload any) {
	if err := e.bus.Broadcast(ctx, realtime.Event{Type: evtType, Payload: payload}); err != nil {
		e.log.Warn("event broadcast failed", "type", evtType, "error", err)
	}
}

func (e *Engine) emitBalanceUpdated(ctx context.Context, userID string, balanceMinor int64, reason, txID string) {
	if err := e.bus.SendToUser(ctx, userID, realtime.Event{
		Type: "wallet:balance_updated",
		Payload: map[string]any{
			"balanceMinor": balanceMinor,
			"currency":     domain.CurrencyUSD,
			"reason":       reason,
			"txId":         txID,
		},
	}); err != nil {
		e.log.Warn("wallet balance event failed", "user_id", userID, "error", err)
	}
}

func mapBetTxError(err error) error {
	switch {
	case errors.Is(err, ledger.ErrInsufficientBalance):
		return newError(CodeInsufficientBalance, "insufficient balance for wager", err)
	case errors.Is(err, domain.ErrBetAlreadyExists):
		return newError(CodeBetAlreadyExists, "player already has an active or queued bet", err)
	case errors.Is(err, domain.ErrInvalidBetAmount):
		return newError(CodeValidationError, err.Error(), err)
	case errors.Is(err, domain.ErrInvalidMultiplier):
		return newError(CodeValidationError, err.Error(), err)
	default:
		return err
	}
}
