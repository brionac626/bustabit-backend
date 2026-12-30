package auth_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

func openAuthTest(t *testing.T) (*sqlite.Store, *auth.Service) {
	t.Helper()
	st, err := sqlite.Open(context.Background(), filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, auth.New(st, auth.DefaultWelcomeBalanceMinor)
}

func TestGuestCreateAndReconciliation(t *testing.T) {
	ctx := context.Background()
	st, svc := openAuthTest(t)

	tok, user, err := svc.CreateGuest(ctx, "")
	if err != nil {
		t.Fatalf("CreateGuest: %v", err)
	}
	if !strings.HasPrefix(tok, "bb_") || !user.IsGuest || !strings.HasPrefix(user.Username, "Guest_") {
		t.Fatalf("unexpected guest user/token: tok=%q user=%+v", tok, user)
	}
	if user.BalanceMinor != auth.DefaultWelcomeBalanceMinor {
		t.Fatalf("expected welcome balance %d, got %d", auth.DefaultWelcomeBalanceMinor, user.BalanceMinor)
	}

	got, err := svc.Authenticate(ctx, tok)
	if err != nil || got.ID != user.ID {
		t.Fatalf("Authenticate failed: got=%+v err=%v", got, err)
	}

	bal, sum, ok, err := st.ReconcileUserBalance(ctx, user.ID)
	if err != nil || !ok || bal != sum {
		t.Fatalf("ledger reconcile failed: bal=%d sum=%d ok=%v err=%v", bal, sum, ok, err)
	}
}

func TestLoginCreateResumeAndTokenRotation(t *testing.T) {
	ctx := context.Background()
	st, svc := openAuthTest(t)

	tok1, u1, err := svc.Login(ctx, "AliceDemo")
	if err != nil {
		t.Fatalf("Login create: %v", err)
	}
	if u1.IsGuest || u1.Username != "AliceDemo" || u1.BalanceMinor != auth.DefaultWelcomeBalanceMinor {
		t.Fatalf("unexpected created user: %+v", u1)
	}

	// Adjust balance to verify resume preserves existing balance.
	if _, err := st.ApplyEntry(ctx, ledger.Entry{
		UserID: u1.ID, Kind: ledger.EntryDeposit, DeltaMinor: 5_000, Currency: "USD", RefID: "bonus_1",
	}); err != nil {
		t.Fatalf("ApplyEntry: %v", err)
	}

	tok2, u2, err := svc.Login(ctx, "AliceDemo")
	if err != nil {
		t.Fatalf("Login resume: %v", err)
	}
	if u2.ID != u1.ID || u2.BalanceMinor != auth.DefaultWelcomeBalanceMinor+5_000 {
		t.Fatalf("expected preserved user/balance, got %+v", u2)
	}
	if tok1 == tok2 {
		t.Fatalf("expected token rotation on login")
	}

	if _, err := svc.Authenticate(ctx, tok1); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("expected old token invalidated, got %v", err)
	}
	if got, err := svc.Authenticate(ctx, tok2); err != nil || got.ID != u1.ID {
		t.Fatalf("expected new token valid, got %+v err=%v", got, err)
	}
}

func TestValidationAndUnauthorized(t *testing.T) {
	ctx := context.Background()
	_, svc := openAuthTest(t)

	for _, bad := range []string{"a", " ", "bad\nname", strings.Repeat("x", 25)} {
		if _, _, err := svc.Login(ctx, bad); !errors.Is(err, auth.ErrInvalidUsername) {
			t.Fatalf("expected ErrInvalidUsername for %q, got %v", bad, err)
		}
		if _, _, err := svc.CreateGuest(ctx, bad); !errors.Is(err, auth.ErrInvalidUsername) {
			t.Fatalf("expected ErrInvalidUsername for guest %q, got %v", bad, err)
		}
	}

	if _, err := svc.Authenticate(ctx, ""); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for empty token, got %v", err)
	}
	if _, err := svc.Authenticate(ctx, "bb_nonexistent"); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for bad token, got %v", err)
	}
}
