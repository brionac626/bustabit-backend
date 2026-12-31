# `bustabit-backend`

Bustabit Demo 的權威遊戲後端服務（**Go `1.27.5`**，與 `payment-mock-service` 統一版本）。

> **當前狀態**：**M5 已完成**（涵蓋 M1 核心引擎與整數帳本、M2 Auth/WS Hub、M3 `pkg/mockpay` 雙向出入金、M4 即時聊天室與虛擬玩家 Bots，以及 M5 Go `1.27.5` 多階段 Dockerfile、`BUSTABIT_DB_PATH` / `AUTO_SEED_SALT_HEX` 設定、零依賴 Prometheus `/metrics` 端點與 CI Docker 建置檢查）。

## 目錄結構

```text
Dockerfile                # Go 1.27.5 多階段建置（alpine:3.21 非 root，含 server 與 seedgen）
cmd/
  server/main.go          # HTTP / WS 服務進入點（/healthz, /readyz, /metrics, /ws, /api/v1/*）
  seedgen/main.go         # 離線反向 SHA-256 雜湊鏈生成與匯入 CLI
db/
  embed.go                # goose 內嵌 SQLite Migration Runner
  migrations/sqlite/      # 00001_init.sql（users, hash_chain, rounds, bets, ledger, wallet, webhook, chat）
internal/
  auth/                   # 遊客／帳號登入、Token 輪替與 SHA-256 雜湊驗證
  bots/                   # 可動態開關與調量的帳本化虛擬玩家 Bots 模擬器（0–50）
  chat/                   # 即時聊天室（近 50 則存檔、Token Bucket 限流、字元淨化、>=10x 大獎賀喜）
  domain/types.go         # 整數貨幣/倍率型別、領域模型與共用哨兵錯誤
  engine/                 # Single-Writer 回合狀態機、單調時鐘裁決、零洩漏 DTO
  fairness/               # 反向雜湊鏈生成、52-bit 爆點、成長公式、100 萬局 RTP 模擬
  httpapi/                # CORS、REST/WS HTTP Router、RFC 7807 錯誤與 /metrics 指標
  ledger/port.go          # LedgerRepository Hexagonal Port 介面與錯誤定義
  payment/                # PaymentProvider Port 與 pkg/mockpay Adapter（Pay-in + M0.5 Payout）
  realtime/port.go        # EventBus Hexagonal Port 介面與 NopEventBus
  store/sqlite/           # SQLite WAL Store（Ledger、Users、Wallet/Webhook、Chat、HashChain）
  wallet/                 # 雙向出入金服務、WITHDRAW_LOCK 凍結與失敗自動補償退款
  ws/                     # coder/websocket Hub（clock:ping/pong、round:snapshot、chat:send）
```

## 常用指令

```bash
make check-go     # 確認 Go 版本為 1.27.5
make vet          # go vet ./...
make test-race    # go test -race -v ./...（含 100 萬局 RTP 與併發競態測試）
make build        # 靜態編譯 server 與 seedgen 至 bin/
make run          # 啟動服務（預設 :8080，自動建庫與 auto-seed 10,000 局雜湊鏈）
```

## Docker 建置與執行

```bash
docker build -t bustabit-backend:local .
docker run --rm -p 8080:8080 -v bustabit_data:/data bustabit-backend:local
```

完整容器編排與準生產上線指引請參閱 [`../bustabit-hub/prod-quickstart/README.md`](../bustabit-hub/prod-quickstart/README.md)。

## 規格與進度

請參閱 sibling 倉庫 [`../bustabit-hub/README.md`](../bustabit-hub/README.md)。
