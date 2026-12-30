package engine

import "time"

// Timer abstracts a cancelable single-shot timer for deterministic engine testing.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock abstracts monotonic wall time and timers used by the game engine.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

type realTimer struct {
	t *time.Timer
}

func (r *realTimer) C() <-chan time.Time { return r.t.C }
func (r *realTimer) Stop() bool          { return r.t.Stop() }

// RealClock uses Go's stdlib monotonic clock (time.Now) and time.NewTimer.
type RealClock struct{}

func (RealClock) Now() time.Time                  { return time.Now() }
func (RealClock) NewTimer(d time.Duration) Timer  { return &realTimer{t: time.NewTimer(d)} }
