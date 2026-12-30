package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

func TestSeedgenCLI(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "seedgen-test.db")
	metaPath := filepath.Join(tmpDir, "meta.json")
	const testSeed = "4d773dcc97ddf76ec26eb16226f82d382df821b1c14503638009f01d0d858415"

	var stdout, stderr bytes.Buffer
	if err := run([]string{
		"--db", dbPath,
		"--length", "25",
		"--seed", testSeed,
		"--out-meta", metaPath,
	}, &stdout, &stderr); err != nil {
		t.Fatalf("first seedgen run failed: %v (stderr: %s)", err, stderr.String())
	}

	var meta chainCommitmentMeta
	if err := json.Unmarshal(stdout.Bytes(), &meta); err != nil {
		t.Fatalf("unmarshal stdout meta: %v", err)
	}
	if meta.ChainLength != 25 || meta.TerminatingHash == "" || meta.ChainID == "" {
		t.Fatalf("unexpected commitment metadata: %+v", meta)
	}

	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatalf("read out-meta: %v", err)
	}
	if strings.Contains(string(rawMeta), testSeed) {
		t.Fatalf("out-meta leaked terminalSeed!")
	}
	if strings.Contains(stdout.String(), testSeed) {
		t.Fatalf("stdout leaked terminalSeed!")
	}

	store, err := sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open sqlite db: %v", err)
	}
	remaining, err := store.RemainingChainHashes(context.Background())
	_ = store.Close()
	if err != nil {
		t.Fatalf("RemainingChainHashes error: %v", err)
	}
	if remaining != 25 {
		t.Fatalf("expected 25 remaining hashes, got %d", remaining)
	}

	// Second run without --force must fail.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"--db", dbPath, "--length", "10"}, &stdout, &stderr); err == nil {
		t.Fatalf("expected duplicate import without --force to fail")
	}

	// Run with --force succeeds and replaces active chain.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"--db", dbPath, "--length", "10", "--force"}, &stdout, &stderr); err != nil {
		t.Fatalf("seedgen --force failed: %v", err)
	}
	store, err = sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite db: %v", err)
	}
	remaining, err = store.RemainingChainHashes(context.Background())
	_ = store.Close()
	if err != nil {
		t.Fatalf("RemainingChainHashes after force error: %v", err)
	}
	if remaining != 10 {
		t.Fatalf("expected 10 remaining hashes after --force, got %d", remaining)
	}
}
