-- +goose Up
CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    is_guest INTEGER NOT NULL DEFAULT 0 CHECK (is_guest IN (0, 1)),
    is_bot INTEGER NOT NULL DEFAULT 0 CHECK (is_bot IN (0, 1)),
    auth_token_hash TEXT UNIQUE,
    balance_minor INTEGER NOT NULL DEFAULT 0 CHECK (balance_minor >= 0),
    currency TEXT NOT NULL DEFAULT 'USD' CHECK (length(currency) = 3),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hash_chain_meta (
    chain_id TEXT PRIMARY KEY,
    salt_hex TEXT NOT NULL,
    terminating_hash TEXT NOT NULL,
    chain_length INTEGER NOT NULL CHECK (chain_length > 0),
    house_edge_pct INTEGER NOT NULL DEFAULT 1,
    max_cap_x100 INTEGER NOT NULL DEFAULT 10000000,
    next_round_id INTEGER NOT NULL DEFAULT 1,
    is_active INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hash_chain (
    chain_id TEXT NOT NULL REFERENCES hash_chain_meta(chain_id) ON DELETE CASCADE,
    round_index INTEGER NOT NULL CHECK (round_index >= 1),
    game_hash TEXT NOT NULL,
    used INTEGER NOT NULL DEFAULT 0 CHECK (used IN (0, 1)),
    PRIMARY KEY (chain_id, round_index)
);

CREATE INDEX IF NOT EXISTS idx_hash_chain_unused
    ON hash_chain (chain_id, used, round_index);

CREATE TABLE IF NOT EXISTS rounds (
    round_id INTEGER PRIMARY KEY,
    chain_id TEXT NOT NULL REFERENCES hash_chain_meta(chain_id),
    round_index INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('WAITING', 'RUNNING', 'CRASHED')),
    game_hash TEXT NOT NULL,
    previous_game_hash TEXT NOT NULL,
    salt_hex TEXT NOT NULL,
    crash_point_x100 INTEGER NOT NULL CHECK (crash_point_x100 >= 100),
    crash_time_ms INTEGER NOT NULL CHECK (crash_time_ms >= 0),
    betting_starts_at_ms INTEGER NOT NULL,
    betting_ends_at_ms INTEGER NOT NULL,
    started_at_ms INTEGER,
    crashed_at_ms INTEGER,
    bet_count INTEGER NOT NULL DEFAULT 0,
    total_wagered_minor INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rounds_state
    ON rounds (state);

CREATE INDEX IF NOT EXISTS idx_rounds_crashed
    ON rounds (state, round_id DESC);

CREATE TABLE IF NOT EXISTS bets (
    bet_id TEXT PRIMARY KEY,
    round_id INTEGER REFERENCES rounds(round_id),
    user_id TEXT NOT NULL REFERENCES users(id),
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    auto_cashout_x100 INTEGER CHECK (auto_cashout_x100 IS NULL OR auto_cashout_x100 >= 101),
    status TEXT NOT NULL CHECK (status IN ('QUEUED', 'ACTIVE', 'CASHED_OUT', 'BUSTED', 'CANCELLED')),
    cashout_x100 INTEGER CHECK (cashout_x100 IS NULL OR cashout_x100 >= 100),
    payout_minor INTEGER NOT NULL DEFAULT 0 CHECK (payout_minor >= 0),
    profit_minor INTEGER NOT NULL DEFAULT 0,
    is_auto_cashout INTEGER NOT NULL DEFAULT 0 CHECK (is_auto_cashout IN (0, 1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_bets_queued_user
    ON bets (user_id)
    WHERE status = 'QUEUED';

CREATE UNIQUE INDEX IF NOT EXISTS idx_bets_round_user_live
    ON bets (round_id, user_id)
    WHERE round_id IS NOT NULL AND status IN ('ACTIVE', 'CASHED_OUT', 'BUSTED');

CREATE INDEX IF NOT EXISTS idx_bets_user_created
    ON bets (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id),
    kind TEXT NOT NULL CHECK (kind IN ('DEPOSIT', 'WITHDRAW_LOCK', 'WITHDRAW_REFUND', 'BET_WAGER', 'BET_WIN', 'BET_CANCEL_REFUND')),
    delta_minor INTEGER NOT NULL CHECK (delta_minor <> 0),
    balance_after_minor INTEGER NOT NULL CHECK (balance_after_minor >= 0),
    currency TEXT NOT NULL DEFAULT 'USD' CHECK (length(currency) = 3),
    ref_id TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ledger_user_kind_ref
    ON ledger_entries (user_id, kind, ref_id)
    WHERE ref_id <> '';

CREATE INDEX IF NOT EXISTS idx_ledger_user_created
    ON ledger_entries (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS wallet_txs (
    tx_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL REFERENCES users(id),
    direction TEXT NOT NULL CHECK (direction IN ('DEPOSIT', 'WITHDRAW')),
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCEEDED', 'FAILED', 'EXPIRED')),
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    currency TEXT NOT NULL DEFAULT 'USD' CHECK (length(currency) = 3),
    idempotency_key TEXT,
    provider_ref_id TEXT,
    checkout_url TEXT,
    destination TEXT,
    failure_code TEXT,
    failure_reason TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_txs_user_idem
    ON wallet_txs (user_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND idempotency_key <> '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_wallet_txs_provider_ref
    ON wallet_txs (provider_ref_id)
    WHERE provider_ref_id IS NOT NULL AND provider_ref_id <> '';

CREATE INDEX IF NOT EXISTS idx_wallet_txs_user_created
    ON wallet_txs (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS webhook_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    processed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS chat_messages (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('user', 'system')),
    user_id TEXT REFERENCES users(id),
    username TEXT NOT NULL,
    body TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    created_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_messages_created
    ON chat_messages (created_at_ms DESC);

-- +goose Down
DROP TABLE IF EXISTS chat_messages;
DROP TABLE IF EXISTS webhook_events;
DROP TABLE IF EXISTS wallet_txs;
DROP TABLE IF EXISTS ledger_entries;
DROP TABLE IF EXISTS bets;
DROP TABLE IF EXISTS rounds;
DROP TABLE IF EXISTS hash_chain;
DROP TABLE IF EXISTS hash_chain_meta;
DROP TABLE IF EXISTS users;
