package fairness

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
)

const (
	// DefaultChainLength is the MVP demo reverse SHA-256 chain length (10,000 rounds).
	DefaultChainLength = 10_000
	// DefaultDemoSaltHex is the shared public salt used in the demo golden vectors.
	DefaultDemoSaltHex = "00000000000000000003f7a8b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0"
)

var (
	ErrInvalidSeed        = errors.New("terminal seed must be a non-empty hex string")
	ErrInvalidChainLength = errors.New("chain length must be at least 1")
)

// GenerateRandomHex32 returns a cryptographically random 32-byte lowercase hex string.
func GenerateRandomHex32() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("read crypto/rand: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// GenerateChain builds a reverse SHA-256 hash chain of the given length from terminalSeedHex.
// hashes[length-1] = terminalSeedHex (final round), hashes[i-1] = SHA256(hashes[i]),
// and terminatingHash = SHA256(hashes[0]) is the public pre-game commitment.
func GenerateChain(terminalSeedHex string, length int) (terminatingHash string, hashes []string, err error) {
	seed := strings.ToLower(strings.TrimSpace(terminalSeedHex))
	if seed == "" {
		return "", nil, ErrInvalidSeed
	}
	if _, err := hex.DecodeString(seed); err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrInvalidSeed, err)
	}
	if length < 1 {
		return "", nil, ErrInvalidChainLength
	}

	hashes = make([]string, length)
	hashes[length-1] = seed
	for i := length - 1; i > 0; i-- {
		hashes[i-1] = NextChainHash(hashes[i])
	}
	terminatingHash = NextChainHash(hashes[0])
	return terminatingHash, hashes, nil
}

// TargetRTPStat reports observed vs theoretical RTP metrics for a single auto-cashout target.
type TargetRTPStat struct {
	TargetX100       int64
	Wins             int
	WinRate          float64
	TheoreticalWinP  float64
	ObservedRTP      float64
	TheoreticalRTP   float64
	StandardErrorRTP float64
}

// RTPSimulationResult summarizes an offline multi-round fairness and RTP simulation.
type RTPSimulationResult struct {
	Rounds                   int
	InstantBustCount         int
	InstantBustRate          float64
	TheoreticalInstantBustP  float64
	InstantBustStandardError float64
	Targets                  []TargetRTPStat
}

// SimulateRTP walks numRounds forward along SHA-256 chain steps from terminalSeedHex
// and evaluates observed RTP against theoretical expectations for each targetX100.
func SimulateRTP(terminalSeedHex, saltHex string, numRounds int, targetsX100 []int64, houseEdgePct, maxCapX100 int64) (RTPSimulationResult, error) {
	if numRounds < 1 {
		return RTPSimulationResult{}, fmt.Errorf("numRounds must be at least 1")
	}
	seed := strings.ToLower(strings.TrimSpace(terminalSeedHex))
	if seed == "" {
		return RTPSimulationResult{}, ErrInvalidSeed
	}
	salt := strings.ToLower(strings.TrimSpace(saltHex))
	if houseEdgePct < 0 || houseEdgePct >= 100 {
		return RTPSimulationResult{}, ErrInvalidHouseEdge
	}

	stats := make([]TargetRTPStat, len(targetsX100))
	theoRTP := float64(100-houseEdgePct) / 100.0
	for i, target := range targetsX100 {
		if target < 100 {
			return RTPSimulationResult{}, ErrInvalidMaxCapX100
		}
		mult := float64(target) / 100.0
		p := float64(100-houseEdgePct) / float64(target)
		if p > 1 {
			p = 1
		}
		se := mult * math.Sqrt(p*(1-p)/float64(numRounds))
		stats[i] = TargetRTPStat{
			TargetX100:       target,
			TheoreticalWinP:  p,
			TheoreticalRTP:   theoRTP,
			StandardErrorRTP: se,
		}
	}

	currentHash := seed
	instantBusts := 0
	for i := 0; i < numRounds; i++ {
		cp, err := ComputeCrashPointX100(currentHash, salt, houseEdgePct, maxCapX100)
		if err != nil {
			return RTPSimulationResult{}, fmt.Errorf("round %d crash point: %w", i+1, err)
		}
		if cp == 100 {
			instantBusts++
		}
		for j := range stats {
			if cp >= stats[j].TargetX100 {
				stats[j].Wins++
			}
		}
		currentHash = NextChainHash(currentHash)
	}

	for j := range stats {
		mult := float64(stats[j].TargetX100) / 100.0
		stats[j].WinRate = float64(stats[j].Wins) / float64(numRounds)
		stats[j].ObservedRTP = stats[j].WinRate * mult
	}

	// Because integer floor maps raw in [100, 101) to 100 as well as raw < 100,
	// P(crashPointX100 == 100) = (1 + houseEdgePct) / 101 (e.g., 2/101 ≈ 0.019802 at 1% edge).
	theoInstantBust := float64(1+houseEdgePct) / 101.0
	seInstantBust := math.Sqrt(theoInstantBust * (1 - theoInstantBust) / float64(numRounds))

	return RTPSimulationResult{
		Rounds:                   numRounds,
		InstantBustCount:         instantBusts,
		InstantBustRate:          float64(instantBusts) / float64(numRounds),
		TheoreticalInstantBustP:  theoInstantBust,
		InstantBustStandardError: seInstantBust,
		Targets:                  stats,
	}, nil
}
