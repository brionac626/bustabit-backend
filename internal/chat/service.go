package chat

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/realtime"
)

const (
	MaxBodyRunes        = 240
	DefaultHistoryLimit = 50
	DefaultRateInterval = 2 * time.Second
	DefaultBurst        = 3
	DefaultBigWinX100   = int64(1000) // 10.00x
)

var (
	ErrEmptyMessage   = errors.New("chat message cannot be empty")
	ErrMessageTooLong = errors.New("chat message exceeds 240 characters")
	ErrRateLimited    = errors.New("chat rate limit exceeded")
)

// Store abstracts chat persistence.
type Store interface {
	InsertChatMessage(ctx context.Context, msg domain.ChatMessage) error
	ListRecentChatMessages(ctx context.Context, limit int) ([]domain.ChatMessage, error)
}

// Config configures chat rate limiting and big-win announcement thresholds.
type Config struct {
	RateInterval        time.Duration
	Burst               int
	BigWinThresholdX100 int64
	Clock               func() time.Time
	Logger              *slog.Logger
}

// BigWinInput describes a settled cashout eligible for a system announcement.
type BigWinInput struct {
	RoundID     int64
	UserID      string
	Username    string
	IsBot       bool
	CashoutX100 int64
	PayoutMinor int64
	ProfitMinor int64
}

type bucket struct {
	tokens   float64
	lastTime time.Time
}

// Service manages real-time chat persistence, sanitization, rate limiting, and big-win broadcasts.
type Service struct {
	store Store
	bus   realtime.EventBus
	cfg   Config
	now   func() time.Time
	log   *slog.Logger

	mu      sync.Mutex
	buckets map[string]*bucket
}

// New constructs a chat Service.
func New(store Store, bus realtime.EventBus, cfg Config) *Service {
	if bus == nil {
		bus = realtime.NopEventBus{}
	}
	if cfg.RateInterval <= 0 {
		cfg.RateInterval = DefaultRateInterval
	}
	if cfg.Burst <= 0 {
		cfg.Burst = DefaultBurst
	}
	if cfg.BigWinThresholdX100 <= 0 {
		cfg.BigWinThresholdX100 = DefaultBigWinX100
	}
	nowFn := cfg.Clock
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Service{
		store:   store,
		bus:     bus,
		cfg:     cfg,
		now:     nowFn,
		log:     logger,
		buckets: make(map[string]*bucket),
	}
}

// SanitizeBody normalizes whitespace, removes ASCII/Unicode control and bidi override runes,
// and validates length (1..240 runes). HTML escaping is handled by safe text rendering on clients.
func SanitizeBody(raw string) (string, error) {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r == '\r' || r == '\n' || r == '\t':
			b.WriteRune(' ')
		case unicode.IsControl(r) || isBidiOverride(r):
			continue
		default:
			b.WriteRune(r)
		}
	}
	clean := strings.TrimSpace(b.String())
	length := utf8.RuneCountInString(clean)
	if length == 0 {
		return "", ErrEmptyMessage
	}
	if length > MaxBodyRunes {
		return "", ErrMessageTooLong
	}
	return clean, nil
}

// SendUserMessage sanitizes, rate-limits, persists, and broadcasts a user chat message.
func (s *Service) SendUserMessage(ctx context.Context, userID, username, rawBody string) (domain.ChatMessage, error) {
	body, err := SanitizeBody(rawBody)
	if err != nil {
		return domain.ChatMessage{}, err
	}
	if !s.allowUser(userID) {
		return domain.ChatMessage{}, ErrRateLimited
	}
	if strings.TrimSpace(username) == "" {
		username = "Player"
	}

	msg := domain.ChatMessage{
		ID:          "msg_" + uuid.NewString(),
		Kind:        domain.ChatKindUser,
		UserID:      userID,
		Username:    username,
		Body:        body,
		CreatedAtMs: s.now().UTC().UnixMilli(),
	}
	if err := s.store.InsertChatMessage(ctx, msg); err != nil {
		return domain.ChatMessage{}, fmt.Errorf("persist user chat message: %w", err)
	}
	s.broadcastMessage(ctx, msg)
	return msg, nil
}

// AnnounceBigWin publishes a system celebration message when a cashout reaches BigWinThresholdX100.
func (s *Service) AnnounceBigWin(ctx context.Context, evt BigWinInput) (domain.ChatMessage, error) {
	if evt.CashoutX100 < s.cfg.BigWinThresholdX100 {
		return domain.ChatMessage{}, nil
	}
	multText := fmt.Sprintf("%.2fx", float64(evt.CashoutX100)/100.0)
	payoutText := fmt.Sprintf("$%.2f", float64(evt.PayoutMinor)/100.0)
	body := fmt.Sprintf("🎉 %s 在第 #%d 局於 %s 成功跳車，贏得 %s！", evt.Username, evt.RoundID, multText, payoutText)

	msg := domain.ChatMessage{
		ID:       "sys_" + uuid.NewString(),
		Kind:     domain.ChatKindSystem,
		Username: "System",
		Body:     body,
		Meta: map[string]any{
			"roundId":     evt.RoundID,
			"username":    evt.Username,
			"isBot":       evt.IsBot,
			"cashoutX100": evt.CashoutX100,
			"payoutMinor": evt.PayoutMinor,
			"profitMinor": evt.ProfitMinor,
		},
		CreatedAtMs: s.now().UTC().UnixMilli(),
	}
	if err := s.store.InsertChatMessage(ctx, msg); err != nil {
		return domain.ChatMessage{}, fmt.Errorf("persist system chat message: %w", err)
	}
	s.broadcastMessage(ctx, msg)
	return msg, nil
}

// ListRecent retrieves recent persisted chat messages in chronological order.
func (s *Service) ListRecent(ctx context.Context, limit int) ([]domain.ChatMessage, error) {
	if limit <= 0 {
		limit = DefaultHistoryLimit
	}
	if limit > 100 {
		limit = 100
	}
	return s.store.ListRecentChatMessages(ctx, limit)
}

func (s *Service) allowUser(userID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	bk, ok := s.buckets[userID]
	if !ok {
		s.buckets[userID] = &bucket{
			tokens:   float64(s.cfg.Burst) - 1,
			lastTime: now,
		}
		return true
	}

	elapsed := now.Sub(bk.lastTime).Seconds()
	if elapsed > 0 {
		refill := elapsed / s.cfg.RateInterval.Seconds()
		bk.tokens += refill
		if bk.tokens > float64(s.cfg.Burst) {
			bk.tokens = float64(s.cfg.Burst)
		}
		bk.lastTime = now
	}

	if bk.tokens < 1.0 {
		return false
	}
	bk.tokens -= 1.0
	return true
}

func (s *Service) broadcastMessage(ctx context.Context, msg domain.ChatMessage) {
	payload := map[string]any{
		"id":          msg.ID,
		"kind":        string(msg.Kind),
		"username":    msg.Username,
		"body":        msg.Body,
		"createdAtMs": msg.CreatedAtMs,
	}
	if msg.UserID != "" {
		payload["userId"] = msg.UserID
	}
	if len(msg.Meta) > 0 {
		payload["meta"] = msg.Meta
	}
	if err := s.bus.Broadcast(ctx, realtime.Event{Type: "chat:message", Payload: payload}); err != nil {
		s.log.Warn("chat broadcast failed", "msg_id", msg.ID, "error", err)
	}
}

func isBidiOverride(r rune) bool {
	return (r >= 0x202A && r <= 0x202E) || (r >= 0x2066 && r <= 0x2069)
}
