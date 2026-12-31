package main

import (
	"context"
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

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/bots"
	"github.com/brionac626/bustabit-backend/internal/chat"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/httpapi"
	"github.com/brionac626/bustabit-backend/internal/payment"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
	"github.com/brionac626/bustabit-backend/internal/wallet"
	"github.com/brionac626/bustabit-backend/internal/ws"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	port := envString("PORT", "8080")
	dbPath := envString("DB_PATH", envString("BUSTABIT_DB_PATH", "./data/bustabit.db"))
	autoSeed := envBool("AUTO_SEED_CHAIN", true)
	autoSeedLen := envInt("AUTO_SEED_LENGTH", fairness.DefaultChainLength)
	autoSeedSalt := strings.ToLower(envString("AUTO_SEED_SALT_HEX", fairness.DefaultDemoSaltHex))
	waitingMs := envInt("WAITING_DURATION_MS", 5000)
	crashedMs := envInt("CRASHED_DURATION_MS", 3000)
	heartbeatMs := envInt("HEARTBEAT_INTERVAL_MS", 300)
	welcomeMinor := envInt64("WELCOME_BALANCE_MINOR", auth.DefaultWelcomeBalanceMinor)
	corsOrigin := envString("CORS_ORIGIN", "*")
	payMockBaseURL := envString("PAYMENT_MOCK_BASE_URL", "http://localhost:8081")
	payMockPublicURL := envString("PAYMENT_MOCK_PUBLIC_URL", payMockBaseURL)
	payMockAPIKey := envString("PAYMENT_MOCK_API_KEY", "bustabit-demo-api-key")
	payMockWebhookSecret := envString("PAYMENT_MOCK_WEBHOOK_SECRET", "bustabit-demo-webhook-secret")
	publicWebhookURL := envString("PUBLIC_WEBHOOK_URL", "http://localhost:"+port+"/api/v1/webhooks/payment")
	frontendReturnURL := envString("FRONTEND_RETURN_URL", "http://localhost:5173/?wallet=return")
	botsEnabled := envBool("BOTS_ENABLED", true)
	botsCount := envInt("BOTS_COUNT", bots.DefaultBotsCount)
	bigWinX100 := envInt64("CHAT_BIG_WIN_X100", chat.DefaultBigWinX100)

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
				SaltHex:         autoSeedSalt,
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

	authSvc := auth.New(store, welcomeMinor)
	hub := ws.NewHub(authSvc, logger)
	payAdapter := payment.NewMockPayAdapter(payment.MockPayConfig{
		BaseURL:       payMockBaseURL,
		PublicBaseURL: payMockPublicURL,
		APIKey:        payMockAPIKey,
		WebhookSecret: payMockWebhookSecret,
	})
	walletSvc := wallet.New(store, payAdapter, hub, wallet.Config{
		WebhookURL: publicWebhookURL,
		ReturnURL:  frontendReturnURL,
		Logger:     logger,
	})
	chatSvc := chat.New(store, hub, chat.Config{
		BigWinThresholdX100: bigWinX100,
		Logger:              logger,
	})
	botsSim := bots.New(store, domain.BotsConfig{
		Enabled: botsEnabled,
		Count:   botsCount,
	}, logger)
	eng := engine.New(store, hub, engine.Config{
		WaitingDuration:   time.Duration(waitingMs) * time.Millisecond,
		CrashedDuration:   time.Duration(crashedMs) * time.Millisecond,
		HeartbeatInterval: time.Duration(heartbeatMs) * time.Millisecond,
		Logger:            logger,
		OnRoundWaiting:    botsSim.OnRoundWaiting,
		OnCashout: func(evt engine.CashoutHookEvent) {
			if _, err := chatSvc.AnnounceBigWin(context.Background(), chat.BigWinInput{
				RoundID:     evt.RoundID,
				UserID:      evt.UserID,
				Username:    evt.Username,
				IsBot:       evt.IsBot,
				CashoutX100: evt.CashoutX100,
				PayoutMinor: evt.PayoutMinor,
				ProfitMinor: evt.ProfitMinor,
			}); err != nil {
				logger.Warn("big-win chat announcement failed", "round_id", evt.RoundID, "error", err)
			}
		},
	})
	hub.BindEngine(eng)
	hub.BindChat(chatSvc)
	botsSim.BindPlacer(eng)

	engineStarted := false
	if err := eng.Start(ctx); err != nil {
		logger.Error("game engine failed to start (service will report degraded on /readyz)", "error", err)
	} else {
		engineStarted = true
	}

	handler := httpapi.NewRouter(httpapi.Config{
		Store:         store,
		Auth:          authSvc,
		Wallet:        walletSvc,
		Chat:          chatSvc,
		Bots:          botsSim,
		Hub:           hub,
		EngineStarted: engineStarted,
		AllowOrigin:   corsOrigin,
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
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
	botsSim.Stop()
	hub.Close()
	if engineStarted {
		eng.Stop()
	}
	logger.Info("bustabit-backend stopped cleanly")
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

func envInt64(key string, fallback int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
		return n
	}
	return fallback
}
