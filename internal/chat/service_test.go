package chat_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/chat"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/realtime"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

type captureBus struct {
	mu     sync.Mutex
	events []realtime.Event
}

func (c *captureBus) Broadcast(_ context.Context, evt realtime.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, evt)
	return nil
}

func (c *captureBus) SendToUser(context.Context, string, realtime.Event) error { return nil }

func (c *captureBus) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

func TestSanitizeBody(t *testing.T) {
	got, err := chat.SanitizeBody("  hello\x00\x07\nworld\u202E!  ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "hello world!" {
		t.Fatalf("expected %q, got %q", "hello world!", got)
	}

	if _, err := chat.SanitizeBody("   \x00\n\t  "); !errors.Is(err, chat.ErrEmptyMessage) {
		t.Fatalf("expected ErrEmptyMessage, got %v", err)
	}

	exact240 := strings.Repeat("中", 240)
	if res, err := chat.SanitizeBody(exact240); err != nil || res != exact240 {
		t.Fatalf("expected 240 CJK runes accepted, got err=%v", err)
	}
	tooLong := strings.Repeat("中", 241)
	if _, err := chat.SanitizeBody(tooLong); !errors.Is(err, chat.ErrMessageTooLong) {
		t.Fatalf("expected ErrMessageTooLong, got %v", err)
	}
}

func TestChatServiceRateLimitAndBigWin(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	user := domain.User{ID: "usr_chat_1", Username: "Chatter", IsGuest: true, Currency: domain.CurrencyUSD}
	if _, err := store.CreateUserWithToken(ctx, user, "", 10000); err != nil {
		t.Fatalf("create user: %v", err)
	}

	var mu sync.Mutex
	curTime := time.Date(2026, 12, 31, 6, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		curTime = curTime.Add(d)
	}

	bus := &captureBus{}
	svc := chat.New(store, bus, chat.Config{
		RateInterval:        2 * time.Second,
		Burst:               3,
		BigWinThresholdX100: 1000,
		Clock:               nowFn,
	})

	// Burst of 3 succeeds.
	for i := 0; i < 3; i++ {
		if _, err := svc.SendUserMessage(ctx, user.ID, user.Username, "msg"); err != nil {
			t.Fatalf("message %d should succeed, got %v", i+1, err)
		}
	}
	// 4th rejected with ErrRateLimited.
	if _, err := svc.SendUserMessage(ctx, user.ID, user.Username, "burst-4"); !errors.Is(err, chat.ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited on 4th rapid message, got %v", err)
	}
	// After 2s refill, next message succeeds.
	advance(2 * time.Second)
	if _, err := svc.SendUserMessage(ctx, user.ID, user.Username, "refilled"); err != nil {
		t.Fatalf("expected refilled message to succeed, got %v", err)
	}

	// Below 10x does not announce.
	if m, err := svc.AnnounceBigWin(ctx, chat.BigWinInput{RoundID: 1, Username: "Chatter", CashoutX100: 999, PayoutMinor: 9990}); err != nil || m.ID != "" {
		t.Fatalf("expected <10x ignored, got msg=%+v err=%v", m, err)
	}

	// >= 10x persists and broadcasts system message.
	sysMsg, err := svc.AnnounceBigWin(ctx, chat.BigWinInput{RoundID: 2, Username: "Chatter", CashoutX100: 1250, PayoutMinor: 12500, ProfitMinor: 11500})
	if err != nil || sysMsg.Kind != domain.ChatKindSystem || !strings.Contains(sysMsg.Body, "12.50x") {
		t.Fatalf("unexpected big-win announcement: msg=%+v err=%v", sysMsg, err)
	}

	recent, err := svc.ListRecent(ctx, 50)
	if err != nil || len(recent) != 5 {
		t.Fatalf("expected 5 persisted messages, got len=%d err=%v", len(recent), err)
	}
	if recent[4].Kind != domain.ChatKindSystem {
		t.Fatalf("expected latest message to be system kind, got %s", recent[4].Kind)
	}
	if bus.count() != 5 {
		t.Fatalf("expected 5 broadcasts, got %d", bus.count())
	}
}
