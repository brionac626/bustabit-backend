package fairness_test

import (
	"math"
	"testing"

	"github.com/brionac626/bustabit-backend/internal/fairness"
)

func TestSimulateOneMillionRoundsRTP(t *testing.T) {
	const numRounds = 1_000_000
	seed := "4d773dcc97ddf76ec26eb16226f82d382df821b1c14503638009f01d0d858415"
	targets := []int64{150, 200, 500, 1000}

	res, err := fairness.SimulateRTP(
		seed,
		fairness.DefaultDemoSaltHex,
		numRounds,
		targets,
		fairness.DefaultHouseEdgePct,
		fairness.DefaultMaxCapX100,
	)
	if err != nil {
		t.Fatalf("SimulateRTP error: %v", err)
	}

	ibDiff := math.Abs(res.InstantBustRate - res.TheoreticalInstantBustP)
	ibLimit := 4 * res.InstantBustStandardError
	t.Logf("rounds=%d instantBust=%d rate=%.6f theo=%.6f SE=%.6f diff=%.6f limit=%.6f",
		res.Rounds, res.InstantBustCount, res.InstantBustRate,
		res.TheoreticalInstantBustP, res.InstantBustStandardError, ibDiff, ibLimit)
	if ibDiff > ibLimit {
		t.Fatalf("instant bust rate outside 4*SE: got %.6f want %.6f +/- %.6f",
			res.InstantBustRate, res.TheoreticalInstantBustP, ibLimit)
	}

	for _, stat := range res.Targets {
		diff := math.Abs(stat.ObservedRTP - stat.TheoreticalRTP)
		limit := 4 * stat.StandardErrorRTP
		t.Logf("target=%.2fx wins=%d winRate=%.6f observedRTP=%.6f theoRTP=%.6f SE=%.6f diff=%.6f limit=%.6f",
			float64(stat.TargetX100)/100.0, stat.Wins, stat.WinRate,
			stat.ObservedRTP, stat.TheoreticalRTP, stat.StandardErrorRTP, diff, limit)
		if diff > limit {
			t.Fatalf("target %.2fx RTP outside 4*SE: got %.6f want %.6f +/- %.6f",
				float64(stat.TargetX100)/100.0, stat.ObservedRTP, stat.TheoreticalRTP, limit)
		}
	}
}
