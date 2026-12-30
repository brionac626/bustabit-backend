# `bustabit-backend`

Bustabit Demo 的權威遊戲後端服務（**Go `1.27.5`**，與 `payment-mock-service` 統一版本）。

> **當前狀態**：**M2 已完成**（SQLite WAL Migrations、整數帳本 `SQLiteLedgerRepository`、`cmd/seedgen` 反向雜湊鏈工具、Single-Writer 遊戲引擎與單調時鐘裁決、遊客／帳號 Auth API、`coder/websocket` WS Hub、CORS/HTTP Router，通過 3 連線 `< 50ms` 同步與零洩漏驗證）。

## 目錄結構

```text
cmd/
  server/main.go          # HTTP / WS 服務進入點（/healthz, /readyz, /ws, /api/v1/auth/*, /api/v1/rounds, /api/v1/fairness/chain）
  seedgen/main.go         # 離線反向 SHA-256 雜湊鏈生成與匯入 CLI
db/
  embed.go                # goose 內嵌 SQLite Migration Runner
  migrations/sqlite/      # 00001_init.sql（users, hash_chain, rounds, bets, ledger, wallet, webhook, chat）
internal/
  auth/                   # 遊客／帳號登入、Token 輪替與 SHA-256 雜湊驗證
  domain/types.go         # 整數貨幣/倍率型別、領域模型與共用哨兵錯誤
  engine/                 # Single-Writer 回合狀態機、單調時鐘裁決、零洩漏 DTO
  fairness/               # 反向雜湊鏈生成、52-bit 爆點、成長公式、100 萬局 RTP 模擬
  httpapi/                # CORS 與 REST/WS HTTP Router（RFC 7807 錯誤格式）
  ledger/port.go          # LedgerRepository Hexagonal Port 介面與錯誤定義
  payment/provider.go     # PaymentProvider Hexagonal Port 介面（含 Pay-in 與 M0.5 Payout）
  realtime/port.go        # EventBus Hexagonal Port 介面與 NopEventBus
  store/sqlite/           # SQLite WAL Store（Ledger、Users、HashChain、Rounds/Bets 原子交易）
  ws/                     # coder/websocket Hub（clock:ping/pong、round:snapshot、慢連線保護）
```

## 常用指令

```bash
make check-go     # 確認 Go 版本為 1.27.5
make vet          # go vet ./...
make test-race    # go test -race -v ./...（含 100 萬局 RTP 與併發競態測試）
make build        # 靜態編譯 server 與 seedgen 至 bin/
make run          # 啟動服務（預設 :8080，自動建庫與 auto-seed 10,000 局雜湊鏈）
```

## 規格與進度

請參閱 sibling 倉庫 [`../bustabit-hub/README.md`](../bustabit-hub/README.md)。
