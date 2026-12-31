package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/bots"
	"github.com/brionac626/bustabit-backend/internal/chat"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/httpapi"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
	"github.com/brionac626/bustabit-backend/internal/ws"
)

func TestM4ChatBotsAndBigWinIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	term, hashes, err := fairness.GenerateChain(strings.Repeat("a", 64), 20)
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}
	if err := store.ImportHashChain(ctx, domain.HashChainMeta{
		ChainID:         "chain_m4_test",
		SaltHex:         fairness.DefaultDemoSaltHex,
		TerminatingHash: term,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       time.Now().UTC(),
	}, hashes, true); err != nil {
		t.Fatalf("import chain: %v", err)
	}

	authSvc := auth.New(store, 100000)
	hub := ws.NewHub(authSvc, nil)
	chatSvc := chat.New(store, hub, chat.Config{
		RateInterval:        2 * time.Second,
		Burst:               3,
		BigWinThresholdX100: 1000,
	})
	botsSim := bots.New(store, domain.BotsConfig{Enabled: true, Count: 20}, nil)
	eng := engine.New(store, hub, engine.Config{
		WaitingDuration: 500 * time.Millisecond,
		CrashedDuration: 500 * time.Millisecond,
		OnRoundWaiting:  botsSim.OnRoundWaiting,
		OnCashout: func(evt engine.CashoutHookEvent) {
			_, _ = chatSvc.AnnounceBigWin(context.Background(), chat.BigWinInput{
				RoundID:     evt.RoundID,
				UserID:      evt.UserID,
				Username:    evt.Username,
				IsBot:       evt.IsBot,
				CashoutX100: evt.CashoutX100,
				PayoutMinor: evt.PayoutMinor,
				ProfitMinor: evt.ProfitMinor,
			})
		},
	})
	hub.BindEngine(eng)
	hub.BindChat(chatSvc)
	botsSim.BindPlacer(eng)

	if err := eng.Start(ctx); err != nil {
		t.Fatalf("engine start: %v", err)
	}
	defer func() {
		botsSim.Stop()
		hub.Close()
		eng.Stop()
	}()

	srv := httptest.NewServer(httpapi.NewRouter(httpapi.Config{
		Store:         store,
		Auth:          authSvc,
		Chat:          chatSvc,
		Bots:          botsSim,
		Hub:           hub,
		EngineStarted: true,
	}))
	defer srv.Close()

	// 1. Bots config GET/PUT + bounds check.
	badCfgResp, err := http.DefaultClient.Do(mustReq(http.MethodPut, srv.URL+"/api/v1/bots/config", `{"enabled":true,"count":51}`))
	if err != nil || badCfgResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for count=51, got status=%v err=%v", badCfgResp.StatusCode, err)
	}
	_ = badCfgResp.Body.Close()

	negCfgResp, err := http.DefaultClient.Do(mustReq(http.MethodPut, srv.URL+"/api/v1/bots/config", `{"enabled":true,"count":-1}`))
	if err != nil || negCfgResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for count=-1, got status=%v err=%v", negCfgResp.StatusCode, err)
	}
	_ = negCfgResp.Body.Close()

	getCfgResp, err := http.Get(srv.URL + "/api/v1/bots/config")
	if err != nil || getCfgResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/bots/config failed: status=%v err=%v", getCfgResp.StatusCode, err)
	}
	var cfg domain.BotsConfig
	_ = json.NewDecoder(getCfgResp.Body).Decode(&cfg)
	_ = getCfgResp.Body.Close()
	if !cfg.Enabled || cfg.Count != 20 {
		t.Fatalf("unexpected bots config: %+v", cfg)
	}

	// 2. Auth + 2 WS clients (authenticated sender + anonymous spectator).
	tok, _, err := authSvc.CreateGuest(ctx, "ChatTester")
	if err != nil {
		t.Fatalf("create guest: %v", err)
	}
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	sender, _, err := websocket.Dial(ctx, wsURL+"?token="+tok, nil)
	if err != nil {
		t.Fatalf("dial sender ws: %v", err)
	}
	defer func() { _ = sender.CloseNow() }()

	spectator, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("dial spectator ws: %v", err)
	}
	defer func() { _ = spectator.CloseNow() }()

	// Spectator cannot send chat.
	if err := spectator.Write(ctx, websocket.MessageText, []byte(`{"type":"chat:send","reqId":"s1","data":{"body":"hi"}}`)); err != nil {
		t.Fatalf("spectator write failed: %v", err)
	}
	waitWSFrame(t, ctx, spectator, func(env wsEnvelope) bool {
		return env.Type == "error" && strings.Contains(string(env.Data), `"UNAUTHORIZED"`)
	})

	// Sender sends 3 rapid messages (control char sanitized) -> allowed; 4th -> RATE_LIMITED.
	for i := 1; i <= 3; i++ {
		payload := `{"type":"chat:send","reqId":"c` + string(rune('0'+i)) + `","data":{"body":"hello\u0007 world ` + string(rune('0'+i)) + `"}}`
		if err := sender.Write(ctx, websocket.MessageText, []byte(payload)); err != nil {
			t.Fatalf("sender write %d failed: %v", i, err)
		}
	}
	if err := sender.Write(ctx, websocket.MessageText, []byte(`{"type":"chat:send","reqId":"c4","data":{"body":"too fast"}}`)); err != nil {
		t.Fatalf("sender write 4 failed: %v", err)
	}
	waitWSFrame(t, ctx, sender, func(env wsEnvelope) bool {
		return env.Type == "error" && env.ReqID == "c4" && strings.Contains(string(env.Data), `"RATE_LIMITED"`)
	})
	// Spectator receives sanitized chat broadcast.
	chatFrame := waitWSFrame(t, ctx, spectator, func(env wsEnvelope) bool {
		return env.Type == "chat:message" && strings.Contains(string(env.Data), `"hello world 1"`)
	})
	if strings.Contains(string(chatFrame.Data), "\x07") {
		t.Fatalf("control character leaked in broadcast: %s", string(chatFrame.Data))
	}

	// 3. Big-win announcement persists and surfaces on GET /api/v1/chat/messages.
	if _, err := chatSvc.AnnounceBigWin(ctx, chat.BigWinInput{
		RoundID:     7,
		Username:    "HighRoller",
		CashoutX100: 1525,
		PayoutMinor: 15250,
		ProfitMinor: 14250,
	}); err != nil {
		t.Fatalf("announce big win failed: %v", err)
	}
	msgResp, err := http.Get(srv.URL + "/api/v1/chat/messages?limit=50")
	if err != nil || msgResp.StatusCode != http.StatusOK {
		t.Fatalf("GET chat messages failed: status=%v err=%v", msgResp.StatusCode, err)
	}
	var msgList struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.NewDecoder(msgResp.Body).Decode(&msgList)
	_ = msgResp.Body.Close()
	if len(msgList.Items) < 4 {
		t.Fatalf("expected >= 4 persisted chat messages, got %d", len(msgList.Items))
	}

	// 4. Wait briefly for bots to place bets and verify bot ledger reconciliation.
	time.Sleep(450 * time.Millisecond)
	bal, sum, ok, err := store.ReconcileUserBalance(ctx, "usr_bot_01")
	if err != nil || !ok || bal != sum {
		t.Fatalf("bot reconciliation failed: bal=%d sum=%d ok=%v err=%v", bal, sum, ok, err)
	}
}

type wsEnvelope struct {
	Type  string          `json:"type"`
	ReqID string          `json:"reqId"`
	Data  json.RawMessage `json:"data"`
}

func waitWSFrame(t *testing.T, ctx context.Context, conn *websocket.Conn, pred func(wsEnvelope) bool) wsEnvelope {
	t.Helper()
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		_, raw, err := conn.Read(deadline)
		if err != nil {
			t.Fatalf("read ws frame failed: %v", err)
		}
		var env wsEnvelope
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		if pred(env) {
			return env
		}
	}
}

func mustReq(method, url, body string) *http.Request {
	req, _ := http.NewRequest(method, url, bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	return req
}
