package fairness_test

import (
	"testing"

	"github.com/brionac626/bustabit-backend/internal/fairness"
)

func TestGenerateChainAgainstGoldenVectors(t *testing.T) {
	v := loadGoldenVectors(t)
	length := len(v.HashChain.Hashes) - 1
	terminating, hashes, err := fairness.GenerateChain(v.HashChain.TerminalSeed, length)
	if err != nil {
		t.Fatalf("GenerateChain error: %v", err)
	}
	if terminating != v.HashChain.TerminatingHash {
		t.Fatalf("terminating hash mismatch: got %s want %s", terminating, v.HashChain.TerminatingHash)
	}
	if len(hashes) != length {
		t.Fatalf("hash count mismatch: got %d want %d", len(hashes), length)
	}
	for i := 0; i < length; i++ {
		want := v.HashChain.Hashes[i+1].Hash
		if hashes[i] != want {
			t.Fatalf("hashes[%d] mismatch: got %s want %s", i, hashes[i], want)
		}
	}
}

func TestGenerateChain10000(t *testing.T) {
	seed, err := fairness.GenerateRandomHex32()
	if err != nil {
		t.Fatalf("GenerateRandomHex32 error: %v", err)
	}
	if len(seed) != 64 {
		t.Fatalf("expected 64 hex chars, got %d", len(seed))
	}

	terminating, hashes, err := fairness.GenerateChain(seed, fairness.DefaultChainLength)
	if err != nil {
		t.Fatalf("GenerateChain(10000) error: %v", err)
	}
	if len(hashes) != fairness.DefaultChainLength {
		t.Fatalf("expected %d hashes, got %d", fairness.DefaultChainLength, len(hashes))
	}
	if !fairness.VerifyChainLink(hashes[0], terminating) {
		t.Fatalf("hashes[0] does not verify against terminating hash")
	}
	for i := 1; i < len(hashes); i++ {
		if !fairness.VerifyChainLink(hashes[i], hashes[i-1]) {
			t.Fatalf("broken chain link at index %d -> %d", i, i-1)
		}
	}
}
