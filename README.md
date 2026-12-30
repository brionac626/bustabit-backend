# `bustabit-backend`

Bustabit Demo 的權威遊戲後端服務（**Go `1.27.5`**，與 `payment-mock-service` 統一版本）。

> **當前狀態**：**M0 骨架已完成**（零外部依賴啟動 `/healthz`、Hexagonal Port 介面定義、數學與 Provably Fair 核心通過 `bustabit-hub` 黃金測試向量）。

## 目錄結構

```text
cmd/
  server/main.go          # HTTP 服務進入點（M0 提供 /healthz 與 graceful shutdown）
  seedgen/main.go         # 離線反向雜湊鏈 CLI 骨架（M1 實作）
internal/
  domain/types.go         # 整數貨幣/倍率型別、回合與注單狀態、CalculatePayoutMinor
  fairness/
    math.go               # 反向雜湊鏈、HMAC-SHA256 52-bit 爆點、指數成長公式
    math_test.go          # 載入黃金測試向量驗證
    testdata/game-math-and-vectors.json
  ledger/port.go          # LedgerRepository Hexagonal Port 介面
  payment/provider.go     # PaymentProvider Hexagonal Port 介面（含 Pay-in 與 M0.5 Payout）
  realtime/port.go        # EventBus Hexagonal Port 介面
```

## 常用指令

```bash
make check-go     # 確認 Go 版本為 1.27.5
make vet          # go vet ./...
make test-race    # go test -race -v ./...
make build        # 靜態編譯 server 與 seedgen 至 bin/
make run          # 啟動 M0 骨架服務（預設 :8080，提供 GET /healthz）
```

## 規格與進度

請參閱 sibling 倉庫 [`../bustabit-hub/README.md`](../bustabit-hub/README.md)。
