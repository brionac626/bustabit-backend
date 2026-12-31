package httpapi_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/brionac626/bustabit-backend/internal/bots"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/httpapi"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

func TestMetricsEndpointM5(t *testing.T) {
	ctx := context.Background()
	st, err := sqlite.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = st.Close() }()

	term, hashes, err := fairness.GenerateChain(strings.Repeat("ab", 32), 25)
	if err != nil {
		t.Fatalf("generate chain: %v", err)
	}
	if err := st.ImportHashChain(ctx, domain.HashChainMeta{
		ChainID:         "chain_m5_metrics",
		SaltHex:         fairness.DefaultDemoSaltHex,
		TerminatingHash: term,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       time.Now().UTC(),
	}, hashes, false); err != nil {
		t.Fatalf("import chain: %v", err)
	}

	botsSim := bots.New(st, domain.BotsConfig{Enabled: true, Count: 12}, nil)
	handler := httpapi.NewRouter(httpapi.Config{
		Store:         st,
		Bots:          botsSim,
		EngineStarted: true,
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Fatalf("expected text/plain content type, got %q", ct)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read metrics body: %v", err)
	}
	body := string(bodyBytes)

	required := []string{
		"bustabit_build_info",
		`milestone="M5"`,
		"bustabit_engine_started 1",
		"bustabit_ws_connected_clients 0",
		"bustabit_hash_chain_remaining 25",
		"bustabit_bots_enabled 1",
		"bustabit_bots_count 12",
		"bustabit_process_uptime_seconds",
		"bustabit_go_goroutines",
	}
	for _, needle := range required {
		if !strings.Contains(body, needle) {
			t.Fatalf("expected metrics body to contain %q, got:\n%s", needle, body)
		}
	}
}
