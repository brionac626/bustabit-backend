package ws_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/httpapi"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
	"github.com/brionac626/bustabit-backend/internal/ws"
)

const (
	// Golden vectors from bustabit-hub/specs/game-math-and-vectors.json
	hashCrash143 = "c7e108f9417b464317ccf76cd211cfa240957f51af5c9cee2e527a584d9c3729" // 1.43x (~5.96s)
	hashCrash280 = "fd112156fe0f4904c4f8ffa3e5fa7d5d572400fafd5c98c20957862b0c70e712" // 2.80x
	hashCrash750 = "44ffef016cb65e576511a1921251e57e1b2c6c52c2ac61e6f4460859604f3666" // 7.50x
)

type testStack struct {
	server *httptest.Server
	store  *sqlite.Store
	hub    *ws.Hub
	eng    *engine.Engine
	wsURL  string
}

func startTestStack(t *testing.T, hashes []string, waitingDur, crashedDur time.Duration) *testStack {
	t.Helper()
	ctx := context.Background()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "ws.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	term := fairness.NextChainHash(hashes[0])
	if err := st.ImportHashChain(ctx, domain.HashChainMeta{
		ChainID:         "chain_ws",
		SaltHex:         fairness.DefaultDemoSaltHex,
		TerminatingHash: term,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       time.Now().UTC(),
	}, hashes, false); err != nil {
		t.Fatalf("ImportHashChain: %v", err)
	}

	authSvc := auth.New(st, auth.DefaultWelcomeBalanceMinor)
	hub := ws.NewHub(authSvc, nil)
	eng := engine.New(st, hub, engine.Config{
		WaitingDuration:   waitingDur,
		CrashedDuration:   crashedDur,
		HeartbeatInterval: 80 * time.Millisecond,
	})
	hub.BindEngine(eng)
	if err := eng.Start(ctx); err != nil {
		t.Fatalf("eng.Start: %v", err)
	}

	router := httpapi.NewRouter(httpapi.Config{
		Store:         st,
		Auth:          authSvc,
		Hub:           hub,
		EngineStarted: true,
		AllowOrigin:   "*",
	})
	srv := httptest.NewServer(router)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	t.Cleanup(func() {
		hub.Close()
		eng.Stop()
		srv.Close()
		_ = st.Close()
	})
	return &testStack{server: srv, store: st, hub: hub, eng: eng, wsURL: wsURL}
}

type authPayload struct {
	Token string `json:"token"`
	User  struct {
		UserID   string `json:"userId"`
		Username string `json:"username"`
		Balance  struct {
			AmountMinor int64 `json:"amountMinor"`
		} `json:"balance"`
	} `json:"user"`
}

func postAuth(t *testing.T, url string, body any) authPayload {
	t.Helper()
	raw, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST %s unexpected status %d", url, resp.StatusCode)
	}
	var out authPayload
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode auth response: %v", err)
	}
	return out
}

type wsMsg struct {
	Type   string          `json:"type"`
	ReqID  string          `json:"reqId"`
	TS     int64           `json:"ts"`
	Data   json.RawMessage `json:"data"`
	Raw    string          `json:"-"`
	RecvAt time.Time       `json:"-"`
}

type wsTestClient struct {
	conn   *websocket.Conn
	msgs   chan wsMsg
	cancel context.CancelFunc
}

func dialWS(t *testing.T, baseURL, token string) *wsTestClient {
	t.Helper()
	url := baseURL
	if token != "" {
		url += "?token=" + token
	}
	ctx, cancel := context.WithCancel(context.Background())
	conn, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		cancel()
		t.Fatalf("websocket.Dial(%s): %v", url, err)
	}
	c := &wsTestClient{
		conn:   conn,
		msgs:   make(chan wsMsg, 256),
		cancel: cancel,
	}
	go func() {
		defer close(c.msgs)
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			recv := time.Now()
			var m wsMsg
			if err := json.Unmarshal(data, &m); err != nil {
				continue
			}
			m.Raw = string(data)
			m.RecvAt = recv
			select {
			case c.msgs <- m:
			case <-ctx.Done():
				return
			}
		}
	}()
	t.Cleanup(func() { c.close() })
	return c
}

func (c *wsTestClient) close() {
	c.cancel()
	_ = c.conn.Close(websocket.StatusNormalClosure, "bye")
}

func (c *wsTestClient) send(t *testing.T, msgType, reqID string, data any) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"type":  msgType,
		"reqId": reqID,
		"ts":    time.Now().UTC().UnixMilli(),
		"data":  data,
	})
	if err != nil {
		t.Fatalf("marshal ws send: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, raw); err != nil {
		t.Fatalf("ws write %s: %v", msgType, err)
	}
}

func (c *wsTestClient) waitType(t *testing.T, want string, onMsg func(wsMsg)) wsMsg {
	t.Helper()
	timeout := time.After(8 * time.Second)
	for {
		select {
		case m, ok := <-c.msgs:
			if !ok {
				t.Fatalf("ws closed while waiting for %q", want)
			}
			if onMsg != nil {
				onMsg(m)
			}
			if m.Type == want {
				return m
			}
		case <-timeout:
			t.Fatalf("timed out waiting for ws message %q", want)
		}
	}
}

func checkZeroLeak(t *testing.T, label string, m wsMsg, secretHash string) {
	t.Helper()
	if m.Type == "round:crashed" {
		return
	}
	if strings.Contains(m.Raw, secretHash) {
		t.Fatalf("ZERO-LEAK VIOLATION (%s / %s): secret gameHash leaked in %s", label, m.Type, m.Raw)
	}
	if m.Type == "round:snapshot" {
		var snap struct {
			Round json.RawMessage `json:"round"`
		}
		if err := json.Unmarshal(m.Data, &snap); err != nil {
			t.Fatalf("unmarshal snapshot: %v", err)
		}
		s := string(snap.Round)
		for _, forbidden := range []string{`"gameHash"`, `"crashPointX100"`, `"crashTimeMs"`} {
			if strings.Contains(s, forbidden) {
				t.Fatalf("ZERO-LEAK VIOLATION (%s snapshot.round): found %s in %s", label, forbidden, s)
			}
		}
		return
	}
	for _, forbidden := range []string{`"gameHash"`, `"crashPointX100"`, `"crashTimeMs"`} {
		if strings.Contains(m.Raw, forbidden) {
			t.Fatalf("ZERO-LEAK VIOLATION (%s / %s): found %s in %s", label, m.Type, forbidden, m.Raw)
		}
	}
}

func Test3ClientSyncClockAndZeroLeak(t *testing.T) {
	st := startTestStack(t, []string{hashCrash280, hashCrash750}, 350*time.Millisecond, 250*time.Millisecond)

	guest := postAuth(t, st.server.URL+"/api/v1/auth/guest", map[string]any{})
	alice := postAuth(t, st.server.URL+"/api/v1/auth/login", map[string]any{"username": "AliceSync"})

	c1 := dialWS(t, st.wsURL, guest.Token)
	c2 := dialWS(t, st.wsURL, alice.Token)
	c3 := dialWS(t, st.wsURL, "") // anonymous spectator

	c1.waitType(t, "round:snapshot", func(m wsMsg) { checkZeroLeak(t, "c1", m, hashCrash280) })
	c2.waitType(t, "round:snapshot", func(m wsMsg) { checkZeroLeak(t, "c2", m, hashCrash280) })
	c3.waitType(t, "round:snapshot", func(m wsMsg) { checkZeroLeak(t, "c3", m, hashCrash280) })

	if got := st.hub.OnlineCount(); got != 3 {
		t.Fatalf("expected 3 online clients, got %d", got)
	}

	// Clock sync ping/pong works without auth.
	sentMs := time.Now().UTC().UnixMilli()
	c3.send(t, "clock:ping", "ping-1", map[string]any{"clientSentMs": sentMs})
	pong := c3.waitType(t, "clock:pong", func(m wsMsg) { checkZeroLeak(t, "c3-ping", m, hashCrash280) })
	if pong.ReqID != "ping-1" {
		t.Fatalf("expected pong reqId ping-1, got %q", pong.ReqID)
	}

	// Anonymous spectator cannot place bets.
	c3.send(t, "bet:place", "spec-bet", map[string]any{"roundId": 1, "amountMinor": 500})
	errMsg := c3.waitType(t, "error", func(m wsMsg) { checkZeroLeak(t, "c3-err", m, hashCrash280) })
	if !strings.Contains(string(errMsg.Data), `"UNAUTHORIZED"`) {
		t.Fatalf("expected UNAUTHORIZED for spectator bet, got %s", string(errMsg.Data))
	}

	// Verify GET /api/v1/rounds/1 hides secrets while WAITING/RUNNING.
	resp, err := http.Get(st.server.URL + "/api/v1/rounds/1")
	if err != nil {
		t.Fatalf("GET /api/v1/rounds/1: %v", err)
	}
	var roundBuf bytes.Buffer
	_, _ = roundBuf.ReadFrom(resp.Body)
	_ = resp.Body.Close()
	if strings.Contains(roundBuf.String(), hashCrash280) || strings.Contains(roundBuf.String(), `"crashPointX100"`) {
		t.Fatalf("ZERO-LEAK VIOLATION in GET /api/v1/rounds/1: %s", roundBuf.String())
	}

	// Measure round:started fan-out arrival spread across all 3 clients (< 50ms DoD).
	var wg sync.WaitGroup
	arrivals := make([]time.Time, 3)
	clients := []*wsTestClient{c1, c2, c3}
	labels := []string{"c1", "c2", "c3"}
	for i := range clients {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			m := clients[idx].waitType(t, "round:started", func(msg wsMsg) {
				checkZeroLeak(t, labels[idx], msg, hashCrash280)
			})
			arrivals[idx] = m.RecvAt
		}(i)
	}
	wg.Wait()

	minT, maxT := arrivals[0], arrivals[0]
	for _, ts := range arrivals[1:] {
		if ts.Before(minT) {
			minT = ts
		}
		if ts.After(maxT) {
			maxT = ts
		}
	}
	spread := maxT.Sub(minT)
	t.Logf("3-client round:started arrival spread: %v", spread)
	if spread >= 50*time.Millisecond {
		t.Fatalf("3-client sync spread %v exceeded 50ms DoD", spread)
	}

	// Verify heartbeat is zero-leak too.
	c1.waitType(t, "round:heartbeat", func(m wsMsg) { checkZeroLeak(t, "c1-hb", m, hashCrash280) })
}

func TestPlayableFlowAndReconnectSnapshot(t *testing.T) {
	st := startTestStack(t, []string{hashCrash143, hashCrash750}, 400*time.Millisecond, 250*time.Millisecond)
	alice := postAuth(t, st.server.URL+"/api/v1/auth/login", map[string]any{"username": "ReconnectPlayer"})

	c := dialWS(t, st.wsURL, alice.Token)
	c.waitType(t, "round:snapshot", nil)

	// Place $10.00 bet during WAITING.
	c.send(t, "bet:place", "b1", map[string]any{"roundId": 1, "amountMinor": 1000})
	c.waitType(t, "bet:placed", nil)

	// Wait for round:started (RUNNING).
	c.waitType(t, "round:started", nil)

	// Simulate F5 refresh / brief disconnect during RUNNING.
	c.close()
	time.Sleep(40 * time.Millisecond)

	c2 := dialWS(t, st.wsURL, alice.Token)
	snapMsg := c2.waitType(t, "round:snapshot", nil)
	var snap struct {
		Round struct {
			RoundID     int64  `json:"roundId"`
			State       string `json:"state"`
			StartedAtMs *int64 `json:"startedAtMs"`
		} `json:"round"`
		MyBet *struct {
			Status      string `json:"status"`
			AmountMinor int64  `json:"amountMinor"`
		} `json:"myBet"`
		MyBalanceMinor *int64 `json:"myBalanceMinor"`
	}
	if err := json.Unmarshal(snapMsg.Data, &snap); err != nil {
		t.Fatalf("unmarshal reconnect snapshot: %v", err)
	}
	if snap.Round.RoundID != 1 || snap.Round.State != "RUNNING" || snap.Round.StartedAtMs == nil {
		t.Fatalf("reconnect snapshot missing RUNNING round state: %+v", snap)
	}
	if snap.MyBet == nil || snap.MyBet.Status != "ACTIVE" || snap.MyBet.AmountMinor != 1000 {
		t.Fatalf("reconnect snapshot failed to restore active bet: %+v", snap)
	}
	if snap.MyBalanceMinor == nil || *snap.MyBalanceMinor != auth.DefaultWelcomeBalanceMinor-1000 {
		t.Fatalf("unexpected balance in reconnect snapshot: %+v", snap)
	}

	// Cash out over the reconnected socket.
	c2.send(t, "bet:cashout", "co1", map[string]any{"roundId": 1})
	coMsg := c2.waitType(t, "bet:cashed_out", nil)
	var co struct {
		CashoutX100 int64 `json:"cashoutX100"`
		PayoutMinor int64 `json:"payoutMinor"`
	}
	if err := json.Unmarshal(coMsg.Data, &co); err != nil {
		t.Fatalf("unmarshal cashout: %v", err)
	}
	if co.CashoutX100 < 100 || co.PayoutMinor < 1000 {
		t.Fatalf("unexpected cashout result: %+v", co)
	}

	// Wait for round:crashed and confirm round 1 secrets are now revealed via REST.
	c2.waitType(t, "round:crashed", nil)
	resp, err := http.Get(st.server.URL + "/api/v1/rounds/1")
	if err != nil {
		t.Fatalf("GET /api/v1/rounds/1 after crash: %v", err)
	}
	var roundBuf bytes.Buffer
	_, _ = roundBuf.ReadFrom(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(roundBuf.String(), hashCrash143) || !strings.Contains(roundBuf.String(), `"crashPointX100":143`) {
		t.Fatalf("expected revealed secrets after CRASHED, got %s", roundBuf.String())
	}

	bal, sum, ok, err := st.store.ReconcileUserBalance(context.Background(), alice.User.UserID)
	if err != nil || !ok || bal != sum {
		t.Fatalf("ledger reconcile failed: bal=%d sum=%d ok=%v err=%v", bal, sum, ok, err)
	}
}
