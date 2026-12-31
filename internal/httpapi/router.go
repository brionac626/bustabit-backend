package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/brionac626/bustabit-backend/internal/auth"
	"github.com/brionac626/bustabit-backend/internal/bots"
	"github.com/brionac626/bustabit-backend/internal/chat"
	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/engine"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/ledger"
	"github.com/brionac626/bustabit-backend/internal/payment"
	"github.com/brionac626/bustabit-backend/internal/wallet"
	"github.com/brionac626/bustabit-backend/internal/ws"
)

// Store abstracts persistence methods exposed over REST.
type Store interface {
	Ping(ctx context.Context) error
	GetActiveChainMeta(ctx context.Context) (domain.HashChainMeta, error)
	RemainingChainHashes(ctx context.Context) (int, error)
	GetRound(ctx context.Context, roundID int64) (domain.RoundRecord, error)
	ListRecentCrashedRounds(ctx context.Context, limit int) ([]domain.RoundRecord, error)
}

// Config configures the HTTP router.
type Config struct {
	Store         Store
	Auth          *auth.Service
	Wallet        *wallet.Service
	Chat          *chat.Service
	Bots          *bots.Simulator
	Hub           *ws.Hub
	EngineStarted bool
	AllowOrigin   string
}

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

type moneyDTO struct {
	AmountMinor int64  `json:"amountMinor"`
	Currency    string `json:"currency"`
}

type userProfileDTO struct {
	UserID   string   `json:"userId"`
	Username string   `json:"username"`
	IsGuest  bool     `json:"isGuest"`
	Balance  moneyDTO `json:"balance"`
}

type authResponseDTO struct {
	Token string         `json:"token"`
	User  userProfileDTO `json:"user"`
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

// NewRouter builds the HTTP API + WebSocket handler with CORS middleware.
func NewRouter(cfg Config) http.Handler {
	allowOrigin := strings.TrimSpace(cfg.AllowOrigin)
	if allowOrigin == "" {
		allowOrigin = "*"
	}
	startedAt := time.Now()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, healthResponse{
			Status:    "ok",
			Service:   "bustabit-backend",
			GoVersion: runtime.Version(),
			Milestone: "M5",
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

		if err := cfg.Store.Ping(r.Context()); err != nil {
			checks["db"] = "error"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		if remaining, err := cfg.Store.RemainingChainHashes(r.Context()); err != nil || remaining <= 0 {
			checks["chain"] = "exhausted"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		if !cfg.EngineStarted {
			checks["engine"] = "stopped"
			status = http.StatusServiceUnavailable
			overall = "degraded"
		}
		writeJSON(w, status, healthResponse{
			Status:    overall,
			Service:   "bustabit-backend",
			GoVersion: runtime.Version(),
			Milestone: "M5",
			Checks:    checks,
		})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		engineStarted := 0
		if cfg.EngineStarted {
			engineStarted = 1
		}
		wsClients := 0
		if cfg.Hub != nil {
			wsClients = cfg.Hub.OnlineCount()
		}
		remainingHashes := -1
		if remaining, err := cfg.Store.RemainingChainHashes(r.Context()); err == nil {
			remainingHashes = remaining
		}
		var currentRoundID int64
		if meta, err := cfg.Store.GetActiveChainMeta(r.Context()); err == nil {
			if meta.NextRoundID > 1 {
				currentRoundID = meta.NextRoundID - 1
			}
		}
		botsEnabled := 0
		botsCount := 0
		if cfg.Bots != nil {
			bc := cfg.Bots.GetConfig()
			if bc.Enabled {
				botsEnabled = 1
			}
			botsCount = bc.Count
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w,
			"# HELP bustabit_build_info Build metadata for bustabit-backend.\n"+
				"# TYPE bustabit_build_info gauge\n"+
				"bustabit_build_info{go_version=%q,milestone=\"M5\"} 1\n"+
				"# HELP bustabit_engine_started Whether the authoritative game engine started successfully.\n"+
				"# TYPE bustabit_engine_started gauge\n"+
				"bustabit_engine_started %d\n"+
				"# HELP bustabit_ws_connected_clients Current number of active WebSocket connections.\n"+
				"# TYPE bustabit_ws_connected_clients gauge\n"+
				"bustabit_ws_connected_clients %d\n"+
				"# HELP bustabit_hash_chain_remaining Unused hashes remaining in the active reverse SHA-256 chain (-1 on error).\n"+
				"# TYPE bustabit_hash_chain_remaining gauge\n"+
				"bustabit_hash_chain_remaining %d\n"+
				"# HELP bustabit_round_current_id Latest allocated round ID in the active hash chain.\n"+
				"# TYPE bustabit_round_current_id gauge\n"+
				"bustabit_round_current_id %d\n"+
				"# HELP bustabit_bots_enabled Whether virtual bot players are enabled.\n"+
				"# TYPE bustabit_bots_enabled gauge\n"+
				"bustabit_bots_enabled %d\n"+
				"# HELP bustabit_bots_count Configured number of virtual bot players.\n"+
				"# TYPE bustabit_bots_count gauge\n"+
				"bustabit_bots_count %d\n"+
				"# HELP bustabit_process_uptime_seconds Process uptime since router initialization.\n"+
				"# TYPE bustabit_process_uptime_seconds gauge\n"+
				"bustabit_process_uptime_seconds %.3f\n"+
				"# HELP bustabit_go_goroutines Current number of goroutines.\n"+
				"# TYPE bustabit_go_goroutines gauge\n"+
				"bustabit_go_goroutines %d\n",
			runtime.Version(),
			engineStarted,
			wsClients,
			remainingHashes,
			currentRoundID,
			botsEnabled,
			botsCount,
			time.Since(startedAt).Seconds(),
			runtime.NumGoroutine(),
		)
	})

	mux.HandleFunc("POST /api/v1/auth/guest", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username string `json:"username"`
		}
		if r.Body != nil {
			if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
				writeProblem(w, http.StatusBadRequest, "Invalid JSON", "request body must be valid JSON")
				return
			}
		}
		token, user, err := cfg.Auth.CreateGuest(r.Context(), req.Username)
		if err != nil {
			handleAuthError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, authResponseDTO{
			Token: token,
			User:  userProfileFromDomain(user),
		})
	})

	mux.HandleFunc("POST /api/v1/auth/login", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Username string `json:"username"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
			writeProblem(w, http.StatusBadRequest, "Invalid JSON", "request body must be valid JSON")
			return
		}
		token, user, err := cfg.Auth.Login(r.Context(), req.Username)
		if err != nil {
			handleAuthError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, authResponseDTO{
			Token: token,
			User:  userProfileFromDomain(user),
		})
	})

	mux.HandleFunc("GET /api/v1/me", func(w http.ResponseWriter, r *http.Request) {
		user, ok := authenticateRequest(w, r, cfg.Auth)
		if !ok {
			return
		}
		writeJSON(w, http.StatusOK, userProfileFromDomain(user))
	})

	mux.HandleFunc("GET /api/v1/wallet/balance", func(w http.ResponseWriter, r *http.Request) {
		user, ok := authenticateRequest(w, r, cfg.Auth)
		if !ok {
			return
		}
		writeJSON(w, http.StatusOK, moneyDTO{
			AmountMinor: user.BalanceMinor,
			Currency:    user.Currency,
		})
	})

	if cfg.Wallet != nil {
		mux.HandleFunc("GET /api/v1/wallet/ledger", func(w http.ResponseWriter, r *http.Request) {
			user, ok := authenticateRequest(w, r, cfg.Auth)
			if !ok {
				return
			}
			limit := parseLimitParam(r, 50)
			entries, err := cfg.Wallet.ListLedger(r.Context(), user.ID, limit)
			if err != nil {
				writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to list ledger entries")
				return
			}
			items := make([]ledgerEntryDTO, 0, len(entries))
			for _, e := range entries {
				items = append(items, ledgerEntryFromDomain(e))
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": items})
		})

		mux.HandleFunc("GET /api/v1/wallet/transactions", func(w http.ResponseWriter, r *http.Request) {
			user, ok := authenticateRequest(w, r, cfg.Auth)
			if !ok {
				return
			}
			limit := parseLimitParam(r, 50)
			txs, err := cfg.Wallet.ListTransactions(r.Context(), user.ID, limit)
			if err != nil {
				writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to list wallet transactions")
				return
			}
			items := make([]walletTxDTO, 0, len(txs))
			for _, tx := range txs {
				items = append(items, walletTxFromDomain(tx))
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": items})
		})

		mux.HandleFunc("POST /api/v1/wallet/deposits", func(w http.ResponseWriter, r *http.Request) {
			user, ok := authenticateRequest(w, r, cfg.Auth)
			if !ok {
				return
			}
			var req struct {
				AmountMinor  int64            `json:"amountMinor"`
				Currency     string           `json:"currency"`
				SimulateMode string           `json:"simulateMode"`
				FaultConfig  *faultOptionsDTO `json:"faultConfig"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
				writeProblem(w, http.StatusBadRequest, "Invalid JSON", "request body must be valid JSON")
				return
			}
			tx, err := cfg.Wallet.CreateDeposit(r.Context(), user.ID, wallet.CreateDepositInput{
				AmountMinor:    req.AmountMinor,
				Currency:       req.Currency,
				SimulateMode:   req.SimulateMode,
				IdempotencyKey: r.Header.Get("Idempotency-Key"),
				Fault:          req.FaultConfig.toDomain(),
			})
			if err != nil {
				handleWalletError(w, err)
				return
			}
			writeJSON(w, http.StatusCreated, walletTxFromDomain(tx))
		})

		mux.HandleFunc("POST /api/v1/wallet/withdrawals", func(w http.ResponseWriter, r *http.Request) {
			user, ok := authenticateRequest(w, r, cfg.Auth)
			if !ok {
				return
			}
			var req struct {
				AmountMinor int64            `json:"amountMinor"`
				Currency    string           `json:"currency"`
				Destination string           `json:"destination"`
				FaultConfig *faultOptionsDTO `json:"faultConfig"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
				writeProblem(w, http.StatusBadRequest, "Invalid JSON", "request body must be valid JSON")
				return
			}
			tx, err := cfg.Wallet.CreateWithdrawal(r.Context(), user.ID, wallet.CreateWithdrawalInput{
				AmountMinor:    req.AmountMinor,
				Currency:       req.Currency,
				Destination:    req.Destination,
				IdempotencyKey: r.Header.Get("Idempotency-Key"),
				Fault:          req.FaultConfig.toDomain(),
			})
			if err != nil {
				handleWalletError(w, err)
				return
			}
			writeJSON(w, http.StatusAccepted, walletTxFromDomain(tx))
		})

		mux.HandleFunc("POST /api/v1/webhooks/payment", func(w http.ResponseWriter, r *http.Request) {
			rawBody, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			if err != nil {
				writeProblem(w, http.StatusBadRequest, "Invalid Body", "failed to read webhook payload")
				return
			}
			headers := map[string]string{
				"X-Payment-Event-Id":  r.Header.Get("X-Payment-Event-Id"),
				"X-Payment-Signature": r.Header.Get("X-Payment-Signature"),
			}
			res, err := cfg.Wallet.HandleWebhook(r.Context(), rawBody, headers)
			if err != nil {
				switch {
				case errors.Is(err, payment.ErrInvalidWebhookSignature):
					writeProblem(w, http.StatusUnauthorized, "Invalid Signature", err.Error())
				case errors.Is(err, payment.ErrInvalidWebhookPayload):
					writeProblem(w, http.StatusBadRequest, "Invalid Payload", err.Error())
				default:
					writeProblem(w, http.StatusInternalServerError, "Webhook Error", "failed to process webhook")
				}
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"status":    "ok",
				"duplicate": res.AlreadyProcessed,
				"ignored":   res.Ignored,
			})
		})
	}

	mux.HandleFunc("GET /api/v1/fairness/chain", func(w http.ResponseWriter, r *http.Request) {
		meta, err := cfg.Store.GetActiveChainMeta(r.Context())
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
		rounds, err := cfg.Store.ListRecentCrashedRounds(r.Context(), limit)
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
		rec, err := cfg.Store.GetRound(r.Context(), roundID)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				writeProblem(w, http.StatusNotFound, "Round Not Found", "round does not exist")
				return
			}
			writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to retrieve round")
			return
		}
		var termHash string
		if meta, err := cfg.Store.GetActiveChainMeta(r.Context()); err == nil {
			termHash = meta.TerminatingHash
		}
		// Zero-leak DTO omits crashPointX100 and gameHash when WAITING or RUNNING.
		writeJSON(w, http.StatusOK, engine.RoundPublicFromRecord(rec, termHash))
	})

	if cfg.Chat != nil {
		mux.HandleFunc("GET /api/v1/chat/messages", func(w http.ResponseWriter, r *http.Request) {
			limit := parseLimitParam(r, 50)
			msgs, err := cfg.Chat.ListRecent(r.Context(), limit)
			if err != nil {
				writeProblem(w, http.StatusInternalServerError, "Internal Error", "failed to list chat messages")
				return
			}
			items := make([]chatMessageDTO, 0, len(msgs))
			for _, m := range msgs {
				items = append(items, chatMessageFromDomain(m))
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": items})
		})
	}

	if cfg.Bots != nil {
		mux.HandleFunc("GET /api/v1/bots/config", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, cfg.Bots.GetConfig())
		})
		mux.HandleFunc("PUT /api/v1/bots/config", func(w http.ResponseWriter, r *http.Request) {
			var req domain.BotsConfig
			if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
				writeProblem(w, http.StatusBadRequest, "Invalid JSON", "request body must be valid JSON")
				return
			}
			updated, err := cfg.Bots.UpdateConfig(req)
			if err != nil {
				writeProblem(w, http.StatusBadRequest, "Invalid Bots Config", err.Error())
				return
			}
			writeJSON(w, http.StatusOK, updated)
		})
	}

	if cfg.Hub != nil {
		mux.HandleFunc("GET /ws", cfg.Hub.HandleWS)
	}

	return withCORS(allowOrigin, mux)
}

func withCORS(allowOrigin string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func authenticateRequest(w http.ResponseWriter, r *http.Request, authSvc *auth.Service) (domain.User, bool) {
	header := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(header) <= 7 || !strings.EqualFold(header[:7], "Bearer ") {
		writeProblem(w, http.StatusUnauthorized, "Unauthorized", "missing bearer token")
		return domain.User{}, false
	}
	user, err := authSvc.Authenticate(r.Context(), strings.TrimSpace(header[7:]))
	if err != nil {
		writeProblem(w, http.StatusUnauthorized, "Unauthorized", "invalid or expired token")
		return domain.User{}, false
	}
	return user, true
}

func handleAuthError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrInvalidUsername):
		writeProblem(w, http.StatusBadRequest, "Invalid Username", err.Error())
	case errors.Is(err, auth.ErrUsernameTaken):
		writeProblem(w, http.StatusConflict, "Username Taken", "username is already in use")
	default:
		writeProblem(w, http.StatusInternalServerError, "Internal Error", "authentication request failed")
	}
}

func handleWalletError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidAmount),
		errors.Is(err, domain.ErrInvalidDestination),
		errors.Is(err, domain.ErrInvalidMode),
		errors.Is(err, wallet.ErrInvalidRequest):
		writeProblem(w, http.StatusBadRequest, "Invalid Request", err.Error())
	case errors.Is(err, ledger.ErrInsufficientBalance):
		writeProblem(w, http.StatusConflict, "Insufficient Balance", "insufficient balance for withdrawal")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		writeProblem(w, http.StatusConflict, "Idempotency Conflict", err.Error())
	case errors.Is(err, wallet.ErrProviderUnavailable):
		writeProblem(w, http.StatusBadGateway, "Payment Provider Error", err.Error())
	default:
		writeProblem(w, http.StatusInternalServerError, "Internal Error", "wallet operation failed")
	}
}

func parseLimitParam(r *http.Request, fallback int) int {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 || parsed > 100 {
		return fallback
	}
	return parsed
}

type faultOptionsDTO struct {
	AutoOutcome            string `json:"autoOutcome"`
	AutoOutcomeDelayMs     int    `json:"autoOutcomeDelayMs"`
	WebhookDelayMs         int    `json:"webhookDelayMs"`
	CorruptSignature       bool   `json:"corruptSignature"`
	DuplicateDeliveryCount int    `json:"duplicateDeliveryCount"`
}

func (f *faultOptionsDTO) toDomain() *payment.FaultConfig {
	if f == nil {
		return nil
	}
	return &payment.FaultConfig{
		AutoOutcome:            f.AutoOutcome,
		AutoOutcomeDelayMs:     f.AutoOutcomeDelayMs,
		WebhookDelayMs:         f.WebhookDelayMs,
		CorruptSignature:       f.CorruptSignature,
		DuplicateDeliveryCount: f.DuplicateDeliveryCount,
	}
}

type walletTxDTO struct {
	TxID          string   `json:"txId"`
	Direction     string   `json:"direction"`
	Status        string   `json:"status"`
	Amount        moneyDTO `json:"amount"`
	ProviderRefID string   `json:"providerRefId,omitempty"`
	CheckoutURL   string   `json:"checkoutUrl,omitempty"`
	Destination   string   `json:"destination,omitempty"`
	FailureReason string   `json:"failureReason,omitempty"`
	CreatedAt     string   `json:"createdAt"`
	UpdatedAt     string   `json:"updatedAt"`
}

func walletTxFromDomain(tx domain.WalletTx) walletTxDTO {
	return walletTxDTO{
		TxID:      tx.TxID,
		Direction: string(tx.Direction),
		Status:    string(tx.Status),
		Amount: moneyDTO{
			AmountMinor: tx.AmountMinor,
			Currency:    tx.Currency,
		},
		ProviderRefID: tx.ProviderRefID,
		CheckoutURL:   tx.CheckoutURL,
		Destination:   tx.Destination,
		FailureReason: tx.FailureReason,
		CreatedAt:     tx.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt:     tx.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

type ledgerEntryDTO struct {
	ID                string `json:"id"`
	Kind              string `json:"kind"`
	DeltaMinor        int64  `json:"deltaMinor"`
	BalanceAfterMinor int64  `json:"balanceAfterMinor"`
	Currency          string `json:"currency"`
	RefID             string `json:"refId,omitempty"`
	CreatedAt         string `json:"createdAt"`
}

func ledgerEntryFromDomain(e ledger.Entry) ledgerEntryDTO {
	return ledgerEntryDTO{
		ID:                e.ID,
		Kind:              string(e.Kind),
		DeltaMinor:        e.DeltaMinor,
		BalanceAfterMinor: e.BalanceAfterMinor,
		Currency:          e.Currency,
		RefID:             e.RefID,
		CreatedAt:         e.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
}

type chatMessageDTO struct {
	ID          string         `json:"id"`
	Kind        string         `json:"kind"`
	UserID      string         `json:"userId,omitempty"`
	Username    string         `json:"username"`
	Body        string         `json:"body"`
	Meta        map[string]any `json:"meta,omitempty"`
	CreatedAtMs int64          `json:"createdAtMs"`
}

func chatMessageFromDomain(m domain.ChatMessage) chatMessageDTO {
	return chatMessageDTO{
		ID:          m.ID,
		Kind:        string(m.Kind),
		UserID:      m.UserID,
		Username:    m.Username,
		Body:        m.Body,
		Meta:        m.Meta,
		CreatedAtMs: m.CreatedAtMs,
	}
}

func userProfileFromDomain(u domain.User) userProfileDTO {
	return userProfileDTO{
		UserID:   u.ID,
		Username: u.Username,
		IsGuest:  u.IsGuest,
		Balance: moneyDTO{
			AmountMinor: u.BalanceMinor,
			Currency:    u.Currency,
		},
	}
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
