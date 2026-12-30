package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
	"github.com/brionac626/bustabit-backend/internal/store/sqlite"
)

type chainCommitmentMeta struct {
	ChainID         string `json:"chainId"`
	TerminatingHash string `json:"terminatingHash"`
	SaltHex         string `json:"saltHex"`
	ChainLength     int    `json:"chainLength"`
	HouseEdgePct    int64  `json:"houseEdgePct"`
	MaxCapX100      int64  `json:"maxCapX100"`
	CreatedAt       string `json:"createdAt"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "seedgen error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("seedgen", flag.ContinueOnError)
	fs.SetOutput(stderr)

	defaultDB := os.Getenv("BUSTABIT_DB_PATH")
	if defaultDB == "" {
		defaultDB = "./data/bustabit.db"
	}

	dbPath := fs.String("db", defaultDB, "Path to SQLite database file")
	length := fs.Int("length", fairness.DefaultChainLength, "Number of round hashes to generate")
	salt := fs.String("salt", fairness.DefaultDemoSaltHex, "Public salt hex string")
	seed := fs.String("seed", "", "Optional terminal seed hex (generated via crypto/rand if omitted)")
	force := fs.Bool("force", false, "Deactivate existing active chain and import a new one")
	outMeta := fs.String("out-meta", "", "Optional path to write public chain commitment JSON (excludes terminalSeed)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if *length < 1 {
		return fmt.Errorf("--length must be >= 1")
	}

	terminalSeed := strings.ToLower(strings.TrimSpace(*seed))
	if terminalSeed == "" {
		var err error
		terminalSeed, err = fairness.GenerateRandomHex32()
		if err != nil {
			return err
		}
	}
	saltHex := strings.ToLower(strings.TrimSpace(*salt))
	if saltHex == "" {
		return fmt.Errorf("--salt must not be empty")
	}

	terminatingHash, hashes, err := fairness.GenerateChain(terminalSeed, *length)
	if err != nil {
		return fmt.Errorf("generate chain: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	store, err := sqlite.Open(ctx, *dbPath)
	if err != nil {
		return fmt.Errorf("open sqlite store: %w", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Now().UTC()
	meta := domain.HashChainMeta{
		ChainID:         "chain_" + uuid.NewString(),
		SaltHex:         saltHex,
		TerminatingHash: terminatingHash,
		ChainLength:     len(hashes),
		HouseEdgePct:    fairness.DefaultHouseEdgePct,
		MaxCapX100:      fairness.DefaultMaxCapX100,
		NextRoundID:     1,
		IsActive:        true,
		CreatedAt:       now,
	}

	if err := store.ImportHashChain(ctx, meta, hashes, *force); err != nil {
		return fmt.Errorf("import hash chain: %w", err)
	}

	commitment := chainCommitmentMeta{
		ChainID:         meta.ChainID,
		TerminatingHash: meta.TerminatingHash,
		SaltHex:         meta.SaltHex,
		ChainLength:     meta.ChainLength,
		HouseEdgePct:    meta.HouseEdgePct,
		MaxCapX100:      meta.MaxCapX100,
		CreatedAt:       now.Format(time.RFC3339),
	}

	encoded, err := json.MarshalIndent(commitment, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal commitment: %w", err)
	}

	if *outMeta != "" {
		if dir := filepath.Dir(*outMeta); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return fmt.Errorf("create out-meta dir: %w", err)
			}
		}
		if err := os.WriteFile(*outMeta, append(encoded, '\n'), 0o600); err != nil {
			return fmt.Errorf("write out-meta: %w", err)
		}
	}

	_, err = fmt.Fprintf(stdout, "%s\n", encoded)
	return err
}
