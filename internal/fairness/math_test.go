package fairness_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/brionac626/bustabit-backend/internal/domain"
	"github.com/brionac626/bustabit-backend/internal/fairness"
)

type goldenVectors struct {
	SpecVersion string `json:"specVersion"`
	Constants   struct {
		Currency        string  `json:"currency"`
		HouseEdgePct    int64   `json:"houseEdgePct"`
		MaxCapX100      int64   `json:"maxCapX100"`
		GrowthRatePerMs float64 `json:"growthRatePerMs"`
		HashBits        int     `json:"hashBits"`
	} `json:"constants"`
	HashChain struct {
		TerminalSeed    string `json:"terminalSeed"`
		SaltHex         string `json:"saltHex"`
		TerminatingHash string `json:"terminatingHash"`
		Hashes          []struct {
			Index int    `json:"index"`
			Hash  string `json:"hash"`
		} `json:"hashes"`
	} `json:"hashChain"`
	CrashPoints []struct {
		Label                  string `json:"label"`
		GameHashHex            string `json:"gameHashHex"`
		SaltHex                string `json:"saltHex"`
		HMACHex                string `json:"hmacHex"`
		ExpectedCrashPointX100 int64  `json:"expectedCrashPointX100"`
	} `json:"crashPoints"`
	RawHMACVectors []struct {
		Label                  string `json:"label"`
		HMACHex                string `json:"hmacHex"`
		ExpectedCrashPointX100 int64  `json:"expectedCrashPointX100"`
	} `json:"rawHmacVectors"`
	GrowthCurve []struct {
		ElapsedMs              int64 `json:"elapsedMs"`
		ExpectedMultiplierX100 int64 `json:"expectedMultiplierX100"`
	} `json:"growthCurve"`
	InverseGrowth []struct {
		MultiplierX100    int64 `json:"multiplierX100"`
		ExpectedElapsedMs int64 `json:"expectedElapsedMs"`
	} `json:"inverseGrowth"`
	Payouts []struct {
		Label               string `json:"label"`
		BetMinor            int64  `json:"betMinor"`
		CashoutX100         int64  `json:"cashoutX100"`
		ExpectedPayoutMinor int64  `json:"expectedPayoutMinor"`
		ExpectedProfitMinor int64  `json:"expectedProfitMinor"`
	} `json:"payouts"`
}

func loadGoldenVectors(t *testing.T) goldenVectors {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "game-math-and-vectors.json"))
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var v goldenVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("unmarshal golden vectors: %v", err)
	}
	return v
}

func TestGoldenVectors(t *testing.T) {
	v := loadGoldenVectors(t)

	t.Run("Constants", func(t *testing.T) {
		if v.Constants.Currency != domain.CurrencyUSD {
			t.Fatalf("currency mismatch: got %q want %q", v.Constants.Currency, domain.CurrencyUSD)
		}
		if v.Constants.HouseEdgePct != fairness.DefaultHouseEdgePct {
			t.Fatalf("houseEdgePct mismatch: got %d want %d", v.Constants.HouseEdgePct, fairness.DefaultHouseEdgePct)
		}
		if v.Constants.MaxCapX100 != fairness.DefaultMaxCapX100 {
			t.Fatalf("maxCapX100 mismatch: got %d want %d", v.Constants.MaxCapX100, fairness.DefaultMaxCapX100)
		}
		if v.Constants.GrowthRatePerMs != fairness.GrowthRatePerMs {
			t.Fatalf("growthRatePerMs mismatch: got %v want %v", v.Constants.GrowthRatePerMs, fairness.GrowthRatePerMs)
		}
		if v.Constants.HashBits != fairness.HashBits {
			t.Fatalf("hashBits mismatch: got %d want %d", v.Constants.HashBits, fairness.HashBits)
		}
	})

	t.Run("HashChain", func(t *testing.T) {
		if len(v.HashChain.Hashes) < 2 {
			t.Fatalf("expected at least 2 hashes in chain")
		}
		byIndex := make(map[int]string, len(v.HashChain.Hashes))
		for _, h := range v.HashChain.Hashes {
			byIndex[h.Index] = h.Hash
		}
		if byIndex[0] != v.HashChain.TerminatingHash {
			t.Fatalf("chain[0] mismatch: got %s want %s", byIndex[0], v.HashChain.TerminatingHash)
		}
		for i := 1; i < len(v.HashChain.Hashes); i++ {
			got := fairness.NextChainHash(byIndex[i])
			if got != byIndex[i-1] {
				t.Fatalf("chain link %d->%d mismatch: got %s want %s", i, i-1, got, byIndex[i-1])
			}
			if !fairness.VerifyChainLink(byIndex[i], byIndex[i-1]) {
				t.Fatalf("VerifyChainLink(%d, %d) returned false", i, i-1)
			}
		}
		if fairness.VerifyChainLink(byIndex[1], byIndex[2]) {
			t.Fatalf("expected reversed chain link verification to fail")
		}
	})

	t.Run("CrashPoints", func(t *testing.T) {
		for _, tc := range v.CrashPoints {
			t.Run(tc.Label, func(t *testing.T) {
				gotHMAC := fairness.ComputeHMACSHA256Hex(tc.GameHashHex, tc.SaltHex)
				if gotHMAC != tc.HMACHex {
					t.Fatalf("hmac mismatch: got %s want %s", gotHMAC, tc.HMACHex)
				}
				got, err := fairness.ComputeCrashPointX100(tc.GameHashHex, tc.SaltHex, v.Constants.HouseEdgePct, v.Constants.MaxCapX100)
				if err != nil {
					t.Fatalf("ComputeCrashPointX100 error: %v", err)
				}
				if got != tc.ExpectedCrashPointX100 {
					t.Fatalf("crashPoint mismatch: got %d want %d", got, tc.ExpectedCrashPointX100)
				}
			})
		}
	})

	t.Run("RawHMACVectors", func(t *testing.T) {
		for _, tc := range v.RawHMACVectors {
			t.Run(tc.Label, func(t *testing.T) {
				got, err := fairness.ComputeCrashPointFromHMACHex(tc.HMACHex, v.Constants.HouseEdgePct, v.Constants.MaxCapX100)
				if err != nil {
					t.Fatalf("ComputeCrashPointFromHMACHex error: %v", err)
				}
				if got != tc.ExpectedCrashPointX100 {
					t.Fatalf("raw hmac crashPoint mismatch: got %d want %d", got, tc.ExpectedCrashPointX100)
				}
			})
		}
	})

	t.Run("GrowthCurve", func(t *testing.T) {
		for _, tc := range v.GrowthCurve {
			got := fairness.MultiplierAtElapsedMs(tc.ElapsedMs)
			if got != tc.ExpectedMultiplierX100 {
				t.Fatalf("elapsedMs=%d: got %d want %d", tc.ElapsedMs, got, tc.ExpectedMultiplierX100)
			}
		}
	})

	t.Run("InverseGrowth", func(t *testing.T) {
		for _, tc := range v.InverseGrowth {
			got := fairness.ElapsedMsForMultiplier(tc.MultiplierX100)
			if got != tc.ExpectedElapsedMs {
				t.Fatalf("multX100=%d: got %d want %d", tc.MultiplierX100, got, tc.ExpectedElapsedMs)
			}
		}
	})

	t.Run("Payouts", func(t *testing.T) {
		for _, tc := range v.Payouts {
			t.Run(tc.Label, func(t *testing.T) {
				payout, profit, err := domain.CalculatePayoutMinor(tc.BetMinor, tc.CashoutX100)
				if err != nil {
					t.Fatalf("CalculatePayoutMinor error: %v", err)
				}
				if payout != tc.ExpectedPayoutMinor || profit != tc.ExpectedProfitMinor {
					t.Fatalf("got (payout=%d, profit=%d) want (payout=%d, profit=%d)", payout, profit, tc.ExpectedPayoutMinor, tc.ExpectedProfitMinor)
				}
			})
		}
	})
}
