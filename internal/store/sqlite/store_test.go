package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

func openTestStore(t *testing.T) *sqlite.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("Open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestWALModeAndLedgerIntegrity(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	mode, err := st.JournalMode(ctx)
	if err != nil {
		t.Fatalf("JournalMode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("expected WAL journal mode on file DB, got %q", mode)
	}

	user := domain.User{ID: "usr_1", Username: "alice", IsGuest: true, Currency: domain.CurrencyUSD}
	if err := st.CreateUser(ctx, user); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// Credit 10,000 cents ($100.00).
	bal, err := st.ApplyEntry(ctx, ledger.Entry{
		UserID:     user.ID,
		Kind:       ledger.EntryDeposit,
		DeltaMinor: 10_000,
		Currency:   domain.CurrencyUSD,
		RefID:      "dep_1",
	})
	if err != nil || bal != 10_000 {
		t.Fatalf("deposit failed: bal=%d err=%v", bal, err)
	}

	// Duplicate ref_id must be rejected idempotently without changing balance.
	balDup, err := st.ApplyEntry(ctx, ledger.Entry{
		UserID:     user.ID,
		Kind:       ledger.EntryDeposit,
		DeltaMinor: 10_000,
		Currency:   domain.CurrencyUSD,
		RefID:      "dep_1",
	})
	if !errors.Is(err, ledger.ErrDuplicateEntry) || balDup != 10_000 {
		t.Fatalf("expected ErrDuplicateEntry with bal=10000, got bal=%d err=%v", balDup, err)
	}

	// Insufficient balance debit must be rejected atomically.
	if _, err := st.ApplyEntry(ctx, ledger.Entry{
		UserID:     user.ID,
		Kind:       ledger.EntryBetWager,
		DeltaMinor: -10_001,
		Currency:   domain.CurrencyUSD,
		RefID:      "wager_too_big",
	}); !errors.Is(err, ledger.ErrInsufficientBalance) {
		t.Fatalf("expected ErrInsufficientBalance, got %v", err)
	}

	// Concurrent debits: 15 goroutines each debiting 1,000 cents from 10,000 balance -> 10 succeed, 5 fail.
	var wg sync.WaitGroup
	var mu sync.Mutex
	succeeded, insufficient := 0, 0
	for i := 0; i < 15; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := st.ApplyEntry(ctx, ledger.Entry{
				UserID:     user.ID,
				Kind:       ledger.EntryBetWager,
				DeltaMinor: -1_000,
				Currency:   domain.CurrencyUSD,
				RefID:      "conc_" + string(rune('a'+idx)),
			})
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				succeeded++
			} else if errors.Is(err, ledger.ErrInsufficientBalance) {
				insufficient++
			} else {
				t.Errorf("unexpected concurrent debit error: %v", err)
			}
		}(i)
	}
	wg.Wait()

	if succeeded != 10 || insufficient != 5 {
		t.Fatalf("concurrent debits mismatch: succeeded=%d insufficient=%d", succeeded, insufficient)
	}

	balance, sum, ok, err := st.ReconcileUserBalance(ctx, user.ID)
	if err != nil || !ok || balance != 0 || sum != 0 {
		t.Fatalf("reconciliation failed: bal=%d sum=%d ok=%v err=%v", balance, sum, ok, err)
	}

	entries, err := st.ListEntries(ctx, user.ID, 50)
	if err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	if len(entries) != 11 {
		t.Fatalf("expected 11 ledger entries, got %d", len(entries))
	}
}

func TestHashChain10000ImportAndConsume(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	seed := "4d773dcc97ddf76ec26eb16226f82d382df821b1c14503638009f01d0d858415"
	terminating, hashes, err := fairness.GenerateChain(seed, fairness.DefaultChainLength)
	if err != nil {
		t.Fatalf("GenerateChain: %v", err)
	}
	meta := domain.HashChainMeta{
		ChainID:         "chain_test",
		SaltHex:         fairness.DefaultDemoSaltHex,
		TerminatingHash: terminating,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       time.Now().UTC(),
	}
	if err := st.ImportHashChain(ctx, meta, hashes, false); err != nil {
		t.Fatalf("ImportHashChain(10000): %v", err)
	}
	if err := st.ImportHashChain(ctx, meta, hashes[:2], false); !errors.Is(err, sqlite.ErrChainAlreadyExists) {
		t.Fatalf("expected ErrChainAlreadyExists, got %v", err)
	}

	rem, err := st.RemainingChainHashes(ctx)
	if err != nil || rem != 10_000 {
		t.Fatalf("expected 10000 remaining, got %d err=%v", rem, err)
	}

	s1, err := st.ConsumeNextChainHash(ctx)
	if err != nil {
		t.Fatalf("ConsumeNextChainHash 1: %v", err)
	}
	if s1.RoundID != 1 || s1.RoundIndex != 1 || s1.GameHash != hashes[0] || s1.PreviousGameHash != terminating {
		t.Fatalf("unexpected round 1 seed: %+v", s1)
	}
	if !fairness.VerifyChainLink(s1.GameHash, s1.PreviousGameHash) {
		t.Fatalf("round 1 chain link invalid")
	}

	s2, err := st.ConsumeNextChainHash(ctx)
	if err != nil {
		t.Fatalf("ConsumeNextChainHash 2: %v", err)
	}
	if s2.RoundID != 2 || s2.RoundIndex != 2 || s2.GameHash != hashes[1] || s2.PreviousGameHash != s1.GameHash {
		t.Fatalf("unexpected round 2 seed: %+v", s2)
	}
	if !fairness.VerifyChainLink(s2.GameHash, s2.PreviousGameHash) {
		t.Fatalf("round 2 chain link invalid")
	}
}

func TestBetAtomicityAndDoubleCashoutGuard(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateUser(ctx, domain.User{ID: "u1", Username: "bob"}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if _, err := st.ApplyEntry(ctx, ledger.Entry{
		UserID: "u1", Kind: ledger.EntryDeposit, DeltaMinor: 5_000, Currency: domain.CurrencyUSD, RefID: "d1",
	}); err != nil {
		t.Fatalf("deposit: %v", err)
	}

	_, hashes, err := fairness.GenerateChain("4d773dcc97ddf76ec26eb16226f82d382df821b1c14503638009f01d0d858415", 2)
	if err != nil {
		t.Fatalf("GenerateChain: %v", err)
	}
	if err := st.ImportHashChain(ctx, domain.HashChainMeta{
		ChainID: "c1", SaltHex: fairness.DefaultDemoSaltHex, TerminatingHash: fairness.NextChainHash(hashes[0]),
		ChainLength: 2, HouseEdgePct: 1, MaxCapX100: 10_000_000, NextRoundID: 1,
	}, hashes, false); err != nil {
		t.Fatalf("ImportHashChain: %v", err)
	}
	seed, err := st.ConsumeNextChainHash(ctx)
	if err != nil {
		t.Fatalf("ConsumeNextChainHash: %v", err)
	}
	if err := st.CreateRound(ctx, domain.RoundRecord{
		RoundID: seed.RoundID, ChainID: seed.ChainID, RoundIndex: seed.RoundIndex,
		State: domain.RoundWaiting, GameHash: seed.GameHash, PreviousGameHash: seed.PreviousGameHash,
		SaltHex: seed.SaltHex, CrashPointX100: 250, CrashTimeMs: 15272,
	}); err != nil {
		t.Fatalf("CreateRound: %v", err)
	}

	rid := seed.RoundID
	bal, err := st.PlaceBetTx(ctx, domain.BetRecord{
		BetID: "bet_1", RoundID: &rid, UserID: "u1", AmountMinor: 1_000,
	})
	if err != nil || bal != 4_000 {
		t.Fatalf("PlaceBetTx failed: bal=%d err=%v", bal, err)
	}

	// Duplicate active bet for same round/user must fail.
	if _, err := st.PlaceBetTx(ctx, domain.BetRecord{
		BetID: "bet_dup", RoundID: &rid, UserID: "u1", AmountMinor: 500,
	}); !errors.Is(err, domain.ErrBetAlreadyExists) {
		t.Fatalf("expected ErrBetAlreadyExists, got %v", err)
	}

	// Race 10 concurrent CashoutBetTx calls on bet_1 -> exactly 1 wins.
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, alreadySettled := 0, 0
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := st.CashoutBetTx(ctx, "bet_1", "u1", 200, 2_000, 1_000, false)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else if errors.Is(err, domain.ErrAlreadySettled) {
				alreadySettled++
			} else {
				t.Errorf("unexpected CashoutBetTx error: %v", err)
			}
		}()
	}
	wg.Wait()

	if wins != 1 || alreadySettled != 9 {
		t.Fatalf("double cashout guard failed: wins=%d alreadySettled=%d", wins, alreadySettled)
	}

	bal, sum, ok, err := st.ReconcileUserBalance(ctx, "u1")
	if err != nil || !ok || bal != 6_000 || sum != 6_000 {
		t.Fatalf("reconcile failed: bal=%d sum=%d ok=%v err=%v", bal, sum, ok, err)
	}
}
