package domain

import (
	"errors"
	"math"
)

const (
	// CurrencyUSD is the canonical 3-letter ISO-4217 currency code aligned with payment-mock-service.
	CurrencyUSD = "USD"
)

// MoneyMinor represents an integer minor-unit amount (e.g., USD cents: 100 = $1.00).
type MoneyMinor int64

// MultiplierX100 represents a multiplier scaled by 100 (e.g., 100 = 1.00x, 250 = 2.50x).
type MultiplierX100 int64

// RoundState represents the authoritative lifecycle state of a crash round.
type RoundState string

const (
	RoundWaiting RoundState = "WAITING"
	RoundRunning RoundState = "RUNNING"
	RoundCrashed RoundState = "CRASHED"
)

// BetStatus represents the lifecycle state of a player bet within a round.
type BetStatus string

const (
	BetQueued    BetStatus = "QUEUED"
	BetActive    BetStatus = "ACTIVE"
	BetCashedOut BetStatus = "CASHED_OUT"
	BetBusted    BetStatus = "BUSTED"
)

var (
	ErrInvalidBetAmount  = errors.New("bet amount must be greater than zero")
	ErrInvalidMultiplier = errors.New("cashout multiplier must be at least 100 (1.00x)")
	ErrPayoutOverflow    = errors.New("payout calculation overflows int64")
)

// CalculatePayoutMinor computes integer floor payout and profit in minor units.
// Formula: payoutMinor = (betMinor * cashoutX100) / 100; profitMinor = payoutMinor - betMinor.
func CalculatePayoutMinor(betMinor int64, cashoutX100 int64) (payoutMinor int64, profitMinor int64, err error) {
	if betMinor <= 0 {
		return 0, 0, ErrInvalidBetAmount
	}
	if cashoutX100 < 100 {
		return 0, 0, ErrInvalidMultiplier
	}
	if betMinor > math.MaxInt64/cashoutX100 {
		return 0, 0, ErrPayoutOverflow
	}
	payoutMinor = (betMinor * cashoutX100) / 100
	profitMinor = payoutMinor - betMinor
	return payoutMinor, profitMinor, nil
}
