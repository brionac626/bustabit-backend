package ws

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/brionac626/bustabit-backend/internal/chat"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/realtime"
)

const (
	wsReadLimitBytes = 16 * 1024
	wsSendQueueSize  = 64
	wsWriteTimeout   = 5 * time.Second
	wsPingInterval   = 25 * time.Second
)

// Envelope is the unified JSON frame format defined in bustabit-hub/specs/ws-protocol.md.
type Envelope struct {
	Type  string `json:"type"`
	ReqID string `json:"reqId,omitempty"`
	TS    int64  `json:"ts"`
	Data  any    `json:"data,omitempty"`
}

type inboundEnvelope struct {
	Type  string          `json:"type"`
	ReqID string          `json:"reqId,omitempty"`
	TS    int64           `json:"ts,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// EngineCommander abstracts authoritative game actions called by WebSocket clients.
type EngineCommander interface {
	PlaceBet(ctx context.Context, req engine.PlaceBetRequest) (engine.PlaceBetResult, error)
	CancelBet(ctx context.Context, req engine.CancelBetRequest) (engine.CancelBetResult, error)
	Cashout(ctx context.Context, req engine.CashoutRequest) (engine.CashoutResult, error)
	GetSnapshot(ctx context.Context, userID string) (engine.SnapshotDTO, error)
}

// ChatCommander abstracts real-time chat submission from WebSocket clients.
type ChatCommander interface {
	SendUserMessage(ctx context.Context, userID, username, body string) (domain.ChatMessage, error)
}

// Authenticator resolves bearer tokens into user records.
type Authenticator interface {
	Authenticate(ctx context.Context, rawToken string) (domain.User, error)
}

type client struct {
	conn     *websocket.Conn
	userID   string
	username string
	send     chan []byte
	cancel   context.CancelFunc
	closed   chan struct{}
	once     sync.Once
}

func (c *client) close() {
	c.once.Do(func() {
		c.cancel()
		close(c.closed)
	})
}

func (c *client) enqueue(payload []byte) bool {
	select {
	case <-c.closed:
		return false
	default:
	}
	select {
	case c.send <- payload:
		return true
	case <-c.closed:
		return false
	default:
		// Slow client: drop so it cannot backpressure the authoritative game engine.
		return false
	}
}

// Hub manages WebSocket connections and implements EventBus for single-node fan-out.
type Hub struct {
	auth   Authenticator
	log    *slog.Logger
	root   context.Context
	cancel context.CancelFunc

	engMu  sync.RWMutex
	engine EngineCommander

	chatMu sync.RWMutex
	chat   ChatCommander

	mu      sync.RWMutex
	clients map[*client]struct{}
	byUser  map[string]map[*client]struct{}
	wg      sync.WaitGroup
}

var _ realtime.EventBus = (*Hub)(nil)

// NewHub constructs an in-memory WebSocket Hub. Call BindEngine before serving connections.
func NewHub(auth Authenticator, logger *slog.Logger) *Hub {
	if logger == nil {
		logger = slog.Default()
	}
	root, cancel := context.WithCancel(context.Background())
	return &Hub{
		auth:    auth,
		log:     logger,
		root:    root,
		cancel:  cancel,
		clients: make(map[*client]struct{}),
		byUser:  make(map[string]map[*client]struct{}),
	}
}

// BindEngine attaches the authoritative Game Engine after both Hub and Engine are instantiated.
func (h *Hub) BindEngine(eng EngineCommander) {
	h.engMu.Lock()
	defer h.engMu.Unlock()
	h.engine = eng
}

// BindChat attaches the real-time chat service for handling chat:send frames.
func (h *Hub) BindChat(chatCmd ChatCommander) {
	h.chatMu.Lock()
	defer h.chatMu.Unlock()
	h.chat = chatCmd
}

func (h *Hub) getEngine() EngineCommander {
	h.engMu.RLock()
	defer h.engMu.RUnlock()
	return h.engine
}

func (h *Hub) getChat() ChatCommander {
	h.chatMu.RLock()
	defer h.chatMu.RUnlock()
	return h.chat
}

// OnlineCount returns the number of active WebSocket connections.
func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// Broadcast serializes evt once and enqueues it to all connected clients.
func (h *Hub) Broadcast(_ context.Context, evt realtime.Event) error {
	raw, err := marshalEvent(evt.Type, "", evt.Payload)
	if err != nil {
		return err
	}

	var slow []*client
	h.mu.RLock()
	for c := range h.clients {
		if !c.enqueue(raw) {
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range slow {
		h.unregisterAndClose(c)
	}
	return nil
}

// SendToUser delivers evt to all active connections owned by userID.
func (h *Hub) SendToUser(_ context.Context, userID string, evt realtime.Event) error {
	if userID == "" {
		return nil
	}
	raw, err := marshalEvent(evt.Type, "", evt.Payload)
	if err != nil {
		return err
	}

	var slow []*client
	h.mu.RLock()
	for c := range h.byUser[userID] {
		if !c.enqueue(raw) {
			slow = append(slow, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range slow {
		h.unregisterAndClose(c)
	}
	return nil
}

// Close terminates all active client sessions and waits for read/write pumps to exit.
func (h *Hub) Close() {
	h.cancel()
	h.mu.RLock()
	all := make([]*client, 0, len(h.clients))
	for c := range h.clients {
		all = append(all, c)
	}
	h.mu.RUnlock()

	for _, c := range all {
		_ = c.conn.Close(websocket.StatusNormalClosure, "server shutdown")
		c.close()
	}
	h.wg.Wait()
}

// HandleWS upgrades an HTTP connection to WebSocket, authenticates optionally,
// pushes round:snapshot immediately, and pumps bidirectional JSON envelopes.
func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
	})
	if err != nil {
		h.log.Warn("websocket accept failed", "error", err)
		return
	}
	conn.SetReadLimit(wsReadLimitBytes)

	var userID, username string
	rawToken := extractWSToken(r)
	if rawToken != "" && h.auth != nil {
		if u, authErr := h.auth.Authenticate(r.Context(), rawToken); authErr == nil {
			userID = u.ID
			username = u.Username
		}
	}

	ctx, cancel := context.WithCancel(h.root)
	c := &client{
		conn:     conn,
		userID:   userID,
		username: username,
		send:     make(chan []byte, wsSendQueueSize),
		cancel:   cancel,
		closed:   make(chan struct{}),
	}

	count := h.register(c)
	h.wg.Add(1)
	go h.writePump(ctx, c)

	if eng := h.getEngine(); eng != nil {
		snap, snapErr := eng.GetSnapshot(ctx, c.userID)
		if snapErr == nil {
			h.sendEnvelope(c, "round:snapshot", "", map[string]any{
				"serverNowMs":    snap.ServerNowMs,
				"onlineCount":    count,
				"round":          snap.Round,
				"activeBets":     snap.ActiveBets,
				"myBet":          snap.MyBet,
				"myQueuedBet":    snap.MyQueuedBet,
				"myBalanceMinor": snap.MyBalanceMinor,
				"recentHistory":  snap.RecentHistory,
			})
		} else {
			h.log.Warn("initial snapshot failed", "error", snapErr)
		}
	}

	_ = h.Broadcast(ctx, realtime.Event{
		Type:    "presence:count",
		Payload: map[string]any{"onlineCount": count},
	})

	defer func() {
		newCount := h.unregister(c)
		c.close()
		_ = conn.CloseNow()
		_ = h.Broadcast(context.Background(), realtime.Event{
			Type:    "presence:count",
			Payload: map[string]any{"onlineCount": newCount},
		})
	}()

	h.readPump(ctx, c)
}

func (h *Hub) register(c *client) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients[c] = struct{}{}
	if c.userID != "" {
		if h.byUser[c.userID] == nil {
			h.byUser[c.userID] = make(map[*client]struct{})
		}
		h.byUser[c.userID][c] = struct{}{}
	}
	return len(h.clients)
}

func (h *Hub) unregister(c *client) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.clients, c)
	if c.userID != "" {
		if conns := h.byUser[c.userID]; conns != nil {
			delete(conns, c)
			if len(conns) == 0 {
				delete(h.byUser, c.userID)
			}
		}
	}
	return len(h.clients)
}

func (h *Hub) unregisterAndClose(c *client) {
	h.unregister(c)
	c.close()
	_ = c.conn.CloseNow()
}

func (h *Hub) writePump(ctx context.Context, c *client) {
	defer h.wg.Done()
	ticker := time.NewTicker(wsPingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.closed:
			return
		case msg := <-c.send:
			wctx, wcancel := context.WithTimeout(ctx, wsWriteTimeout)
			err := c.conn.Write(wctx, websocket.MessageText, msg)
			wcancel()
			if err != nil {
				c.close()
				return
			}
		case <-ticker.C:
			pctx, pcancel := context.WithTimeout(ctx, wsWriteTimeout)
			err := c.conn.Ping(pctx)
			pcancel()
			if err != nil {
				c.close()
				return
			}
		}
	}
}

func (h *Hub) readPump(ctx context.Context, c *client) {
	for {
		msgType, data, err := c.conn.Read(ctx)
		if err != nil {
			return
		}
		if msgType != websocket.MessageText {
			continue
		}

		var env inboundEnvelope
		if err := json.Unmarshal(data, &env); err != nil {
			h.sendError(c, engine.CodeValidationError, "invalid JSON envelope", "")
			continue
		}
		h.dispatchMessage(ctx, c, env)
	}
}

func (h *Hub) dispatchMessage(ctx context.Context, c *client, env inboundEnvelope) {
	switch env.Type {
	case "clock:ping":
		var req struct {
			ClientSentMs int64 `json:"clientSentMs"`
		}
		if len(env.Data) > 0 {
			if err := json.Unmarshal(env.Data, &req); err != nil {
				h.sendError(c, engine.CodeValidationError, "invalid clock:ping payload", env.ReqID)
				return
			}
		}
		h.sendEnvelope(c, "clock:pong", env.ReqID, map[string]any{
			"clientSentMs": req.ClientSentMs,
			"serverNowMs":  time.Now().UTC().UnixMilli(),
		})

	case "bet:place":
		if c.userID == "" {
			h.sendError(c, "UNAUTHORIZED", "authentication required to place a bet", env.ReqID)
			return
		}
		eng := h.getEngine()
		if eng == nil {
			h.sendError(c, engine.CodeEngineStopped, "game engine unavailable", env.ReqID)
			return
		}
		var req struct {
			RoundID         int64  `json:"roundId"`
			AmountMinor     int64  `json:"amountMinor"`
			AutoCashoutX100 *int64 `json:"autoCashoutX100"`
			QueueIfRunning  bool   `json:"queueIfRunning"`
		}
		if err := json.Unmarshal(env.Data, &req); err != nil {
			h.sendError(c, engine.CodeValidationError, "invalid bet:place payload", env.ReqID)
			return
		}
		if _, err := eng.PlaceBet(ctx, engine.PlaceBetRequest{
			UserID:          c.userID,
			RoundID:         req.RoundID,
			AmountMinor:     req.AmountMinor,
			AutoCashoutX100: req.AutoCashoutX100,
			QueueIfRunning:  req.QueueIfRunning,
		}); err != nil {
			h.sendEngineError(c, err, env.ReqID)
		}

	case "bet:cancel":
		if c.userID == "" {
			h.sendError(c, "UNAUTHORIZED", "authentication required to cancel a bet", env.ReqID)
			return
		}
		eng := h.getEngine()
		if eng == nil {
			h.sendError(c, engine.CodeEngineStopped, "game engine unavailable", env.ReqID)
			return
		}
		var req struct {
			RoundID int64 `json:"roundId"`
		}
		if len(env.Data) > 0 {
			if err := json.Unmarshal(env.Data, &req); err != nil {
				h.sendError(c, engine.CodeValidationError, "invalid bet:cancel payload", env.ReqID)
				return
			}
		}
		if _, err := eng.CancelBet(ctx, engine.CancelBetRequest{
			UserID:  c.userID,
			RoundID: req.RoundID,
		}); err != nil {
			h.sendEngineError(c, err, env.ReqID)
		}

	case "bet:cashout":
		if c.userID == "" {
			h.sendError(c, "UNAUTHORIZED", "authentication required to cash out", env.ReqID)
			return
		}
		eng := h.getEngine()
		if eng == nil {
			h.sendError(c, engine.CodeEngineStopped, "game engine unavailable", env.ReqID)
			return
		}
		var req struct {
			RoundID int64 `json:"roundId"`
		}
		if len(env.Data) > 0 {
			if err := json.Unmarshal(env.Data, &req); err != nil {
				h.sendError(c, engine.CodeValidationError, "invalid bet:cashout payload", env.ReqID)
				return
			}
		}
		// Never accept multiplier or timestamp from the client.
		if _, err := eng.Cashout(ctx, engine.CashoutRequest{
			UserID:  c.userID,
			RoundID: req.RoundID,
		}); err != nil {
			h.sendEngineError(c, err, env.ReqID)
		}

	case "chat:send":
		if c.userID == "" {
			h.sendError(c, "UNAUTHORIZED", "authentication required to send chat messages", env.ReqID)
			return
		}
		chatCmd := h.getChat()
		if chatCmd == nil {
			h.sendError(c, "INTERNAL_ERROR", "chat service unavailable", env.ReqID)
			return
		}
		var req struct {
			Body string `json:"body"`
		}
		if err := json.Unmarshal(env.Data, &req); err != nil {
			h.sendError(c, engine.CodeValidationError, "invalid chat:send payload", env.ReqID)
			return
		}
		if _, err := chatCmd.SendUserMessage(ctx, c.userID, c.username, req.Body); err != nil {
			switch {
			case errors.Is(err, chat.ErrRateLimited):
				h.sendError(c, "RATE_LIMITED", "sending messages too quickly, please slow down", env.ReqID)
			case errors.Is(err, chat.ErrEmptyMessage), errors.Is(err, chat.ErrMessageTooLong):
				h.sendError(c, engine.CodeValidationError, err.Error(), env.ReqID)
			default:
				h.log.Error("unexpected chat error over ws", "error", err)
				h.sendError(c, "INTERNAL_ERROR", "failed to send chat message", env.ReqID)
			}
		}

	default:
		h.sendError(c, engine.CodeValidationError, "unsupported message type", env.ReqID)
	}
}

func (h *Hub) sendEnvelope(c *client, msgType, reqID string, data any) {
	raw, err := marshalEvent(msgType, reqID, data)
	if err != nil {
		return
	}
	if !c.enqueue(raw) {
		h.unregisterAndClose(c)
	}
}

func (h *Hub) sendError(c *client, code, message, reqID string) {
	h.sendEnvelope(c, "error", reqID, map[string]any{
		"code":    code,
		"message": message,
		"reqId":   reqID,
	})
}

func (h *Hub) sendEngineError(c *client, err error, reqID string) {
	var engErr *engine.EngineError
	if errors.As(err, &engErr) {
		h.sendError(c, engErr.Code, engErr.Message, reqID)
		return
	}
	h.log.Error("unexpected engine error over ws", "error", err)
	h.sendError(c, "INTERNAL_ERROR", "internal server error", reqID)
}

func marshalEvent(msgType, reqID string, data any) ([]byte, error) {
	return json.Marshal(Envelope{
		Type:  msgType,
		ReqID: reqID,
		TS:    time.Now().UTC().UnixMilli(),
		Data:  data,
	})
}

func extractWSToken(r *http.Request) string {
	if tok := strings.TrimSpace(r.URL.Query().Get("token")); tok != "" {
		return tok
	}
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authHeader) > 7 && strings.EqualFold(authHeader[:7], "Bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return ""
}
