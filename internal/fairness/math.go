package fairness

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	// DefaultHouseEdgePct is the canonical Bustabit house edge percentage (1% => 99% RTP).
	DefaultHouseEdgePct int64 = 1
	// DefaultMaxCapX100 caps extreme heavy-tail multipliers at 100,000.00x.
	DefaultMaxCapX100 int64 = 10_000_000
	// GrowthRatePerMs is the deterministic exponential curve constant k in M(t) = e^(k * t).
	GrowthRatePerMs float64 = 0.00006
	// HashBits uses 52 bits (13 hex chars) to match IEEE 754 safe integer precision across Go/JS.
	HashBits = 52

	twoPow52 uint64 = 1 << HashBits // 4503599627370496
)

var (
	ErrInvalidHMACHex    = errors.New("hmac hex must contain at least 13 valid hex characters")
	ErrInvalidHouseEdge  = errors.New("house edge percentage must be between 0 and 99")
	ErrInvalidMaxCapX100 = errors.New("max multiplier cap must be at least 100 (1.00x)")
)

// NextChainHash returns lowercase hex SHA256(UTF8(seedHex)).
func NextChainHash(seedHex string) string {
	sum := sha256.Sum256([]byte(seedHex))
	return hex.EncodeToString(sum[:])
}

// VerifyChainLink checks whether SHA256(gameHashHex) equals previousHashHex.
func VerifyChainLink(gameHashHex, previousHashHex string) bool {
	computed := NextChainHash(strings.ToLower(strings.TrimSpace(gameHashHex)))
	expected := strings.ToLower(strings.TrimSpace(previousHashHex))
	if len(computed) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(computed), []byte(expected)) == 1
}

// ComputeHMACSHA256Hex returns lowercase hex HMAC-SHA256(key=UTF8(saltHex), message=UTF8(gameHashHex)).
func ComputeHMACSHA256Hex(gameHashHex, saltHex string) string {
	mac := hmac.New(sha256.New, []byte(saltHex))
	_, _ = mac.Write([]byte(gameHashHex))
	return hex.EncodeToString(mac.Sum(nil))
}

// ComputeCrashPointFromHMACHex converts an HMAC-SHA256 hex digest to a crash multiplier (x100)
// using exact uint64 integer division.
func ComputeCrashPointFromHMACHex(hmacHex string, houseEdgePct int64, maxCapX100 int64) (int64, error) {
	if houseEdgePct < 0 || houseEdgePct >= 100 {
		return 0, ErrInvalidHouseEdge
	}
	if maxCapX100 < 100 {
		return 0, ErrInvalidMaxCapX100
	}
	clean := strings.TrimSpace(hmacHex)
	if len(clean) < 13 {
		return 0, ErrInvalidHMACHex
	}
	r, err := strconv.ParseUint(clean[:13], 16, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalidHMACHex, err)
	}
	if r >= twoPow52 {
		return 0, ErrInvalidHMACHex
	}

	numerator := uint64(100-houseEdgePct) * twoPow52
	denom := twoPow52 - r
	raw := numerator / denom

	if raw < 100 {
		return 100, nil
	}
	if raw > uint64(maxCapX100) {
		return maxCapX100, nil
	}
	return int64(raw), nil
}

// ComputeCrashPointX100 computes the crash multiplier (x100) from gameHashHex and public saltHex.
func ComputeCrashPointX100(gameHashHex, saltHex string, houseEdgePct int64, maxCapX100 int64) (int64, error) {
	hmacHex := ComputeHMACSHA256Hex(gameHashHex, saltHex)
	return ComputeCrashPointFromHMACHex(hmacHex, houseEdgePct, maxCapX100)
}

// MultiplierAtElapsedMs returns floor(100 * exp(0.00006 * elapsedMs)), clamped to >= 100.
func MultiplierAtElapsedMs(elapsedMs int64) int64 {
	if elapsedMs <= 0 {
		return 100
	}
	v := math.Floor(100.0 * math.Exp(GrowthRatePerMs*float64(elapsedMs)))
	if v < 100 {
		return 100
	}
	if v > float64(DefaultMaxCapX100) {
		return DefaultMaxCapX100
	}
	return int64(v)
}

// ElapsedMsForMultiplier returns ceil(ln(multX100 / 100) / 0.00006), clamped to >= 0.
func ElapsedMsForMultiplier(multX100 int64) int64 {
	if multX100 <= 100 {
		return 0
	}
	return int64(math.Ceil(math.Log(float64(multX100)/100.0) / GrowthRatePerMs))
}
