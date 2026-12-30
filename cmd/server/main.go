package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/realtime"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

type healthResponse struct {
	Status    string            `json:"status"`
	Service   string            `json:"service"`
	GoVersion string            `json:"goVersion"`
	Milestone string            `json:"milestone"`
	Checks    map[string]string `json:"checks,omitempty"`
}

type problemDetail struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

type fairnessChainInfo struct {
	TerminatingHash string  `json:"terminatingHash"`
	SaltHex         string  `json:"saltHex"`
	ChainLength     int     `json:"chainLength"`
	CurrentRoundID  int64   `json:"currentRoundId"`
	HouseEdgePct    int64   `json:"houseEdgePct"`
	MaxCapX100      int64   `json:"maxCapX100"`
	GrowthRatePerMs float64 `json:"growthRatePerMs"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	port := envString("PORT", "8080")
	dbPath := envString("DB_PATH", "./data/bustabit.db")
	autoSeed := envBool("AUTO_SEED_CHAIN", true)
	autoSeedLen := envInt("AUTO_SEED_LENGTH", fairness.DefaultChainLength)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		logger.Error("failed to open sqlite store", "db_path", dbPath, "error", err)
		os.Exit(1)
	}
	defer func() { _ = store.Close() }()

	if autoSeed {
		remaining, err := store.RemainingChainHashes(ctx)
		if err != nil {
			logger.Error("failed to check hash chain", "error", err)
			os.Exit(1)
		}
		if remaining == 0 {
			seed, err := fairness.GenerateRandomHex32()
			if err != nil {
				logger.Error("failed to generate chain seed", "error", err)
				os.Exit(1)
			}
			terminating, hashes, err := fairness.GenerateChain(seed, autoSeedLen)
			if err != nil {
				logger.Error("failed to generate hash chain", "error", err)
				os.Exit(1)
			}
			meta := domain.HashChainMeta{
				ChainID:         "chain_" + uuid.NewString(),
				SaltHex:         fairness.DefaultDemoSaltHex,
				TerminatingHash: terminating,
				ChainLength:     len(hashes),
				HouseEdgePct:    fairness.DefaultHouseEdgePct,
				MaxCapX100:      fairness.DefaultMaxCapX100,
				NextRoundID:     1,
				IsActive:        true,
				CreatedAt:       time.Now().UTC(),
			}
			if err := store.ImportHashChain(ctx, meta, hashes, true); err != nil {
				logger.Error("failed to auto-seed hash chain", "error", err)
				os.Exit(1)
			}
			logger.Info("auto-seeded reverse SHA-256 hash chain", "chain_id", meta.ChainID, "length", meta.ChainLength)
		}
	}

	eng := engine.New(store, realtime.NopEventBus{}, engine.Config{Logger: logger})
	engineStarted := false
	if err := eng.Start(ctx); err != nil {
		logger.Error("game engine failed to start (service will report degraded on /readyz)", "error", err)
	} else {
		engineStarted = true
		defer eng.Stop()
	}

	mux := newHTTPMux(store, eng, engineStarted)
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("starting bustabit-backend", "addr", srv.Addr, "go_version", runtime.Version(), "db_path", dbPath)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
	if engineStarted {
		eng.Stop()
	}
	logger.Info("bustabit-backend stopped cleanly")
}

func newHTTPMux(store *sqlite.Store, eng *engine.Engine, engineStarted bool) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, healthResponse{
			Status:    "ok",
			Service:   "bustabit-backend",
			GoVersion: runtime.Version(),
			Milestone: "M1",
		})
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		checks := map[string]string{
			"db":     "ok",
			"chain":  "ok",
			"engine": "ok",
		}
		status := http.StatusOK
		overall := "ready"

		if err := store.Ping(r.Context()); err != nil {
			checks["db"] = "error"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		if remaining, err := store.RemainingChainHashes(r.Context()); err != nil || remaining <= 0 {
			checks["chain"] = "exhausted"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		if !engineStarted {
			checks["engine"] = "stopped"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		writeJSON(w, status, healthResponse{
			Status:    overall,
			Service:   "bustabit-backend",
			GoVersion: runtime.Version(),
			Milestone: "M1",
			Checks:    checks,
		})
	})

	mux.HandleFunc("GET /api/v1/fairness/chain", func(w http.ResponseWriter, r *http.Request) {
		meta, err := store.GetActiveChainMeta(r.Context())
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				writeProblem(w, http.StatusNotFound, "Chain Not Found", "no active hash chain configured")
				return
			}
			writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to load hash chain metadata")
			return
		}
		currentRoundID := meta.NextRoundID - 1
		if currentRoundID < 0 {
			currentRoundID = 0
		}
		writeJSON(w, http.StatusOK, fairnessChainInfo{
			TerminatingHash: meta.TerminatingHash,
			SaltHex:         meta.SaltHex,
			ChainLength:     meta.ChainLength,
			CurrentRoundID:  currentRoundID,
			HouseEdgePct:    meta.HouseEdgePct,
			MaxCapX100:      meta.MaxCapX100,
			GrowthRatePerMs: fairness.GrowthRatePerMs,
		})
	})

	mux.HandleFunc("GET /api/v1/rounds", func(w http.ResponseWriter, r *http.Request) {
		limit := 30
		if raw := r.URL.Query().Get("limit"); raw != "" {
			if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 1 && parsed <= 100 {
				limit = parsed
			}
		}
		rounds, err := store.ListRecentCrashedRounds(r.Context(), limit)
		if err != nil {
			writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to list rounds")
			return
		}
		items := make([]engine.RoundPublic, 0, len(rounds))
		for _, rec := range rounds {
			items = append(items, engine.RoundPublicFromRecord(rec, ""))
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	})

	mux.HandleFunc("GET /api/v1/rounds/{roundId}", func(w http.ResponseWriter, r *http.Request) {
		roundID, err := strconv.ParseInt(r.PathValue("roundId"), 10, 64)
		if err != nil || roundID <= 0 {
			writeProblem(w, http.StatusBadRequest, "Invalid Round ID", "roundId must be a positive integer")
			return
		}
		rec, err := store.GetRound(r.Context(), roundID)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				writeProblem(w, http.StatusNotFound, "Round Not Found", "round does not exist")
				return
			}
			writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to retrieve round")
			return
		}
		var termHash string
		if meta, err := store.GetActiveChainMeta(r.Context()); err == nil {
			termHash = meta.TerminatingHash
		}
		// Zero-leak DTO omits crashPointX100 and gameHash when WAITING or RUNNING.
		writeJSON(w, http.StatusOK, engine.RoundPublicFromRecord(rec, termHash))
	})

	_ = eng
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeProblem(w http.ResponseWriter, status int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problemDetail{
		Type:   "about:blank",
		Title:  title,
		Status: status,
		Detail: detail,
	})
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	if v == "" {
		return fallback
	}
	return v == "1" || v == "true" || v == "yes"
}

func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	if n, err := strconv.Atoi(v); err == nil && n > 0 {
		return n
	}
	return fallback
}
