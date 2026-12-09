package zerolog

import (
	"math/rand"
	"sync/atomic"
	"time"
)

var (
	// Often samples log every ~ 10 events.
	Often = RandomSampler(10)
	// Sometimes samples log every ~ 100 events.
	Sometimes = RandomSampler(100)
	// Rarely samples log every ~ 1000 events.
	Rarely = RandomSampler(1000)
)

// Sampler defines an interface to a log sampler.
type Sampler interface {
	// Sample returns true if the event should be part of the sample, false if
	// the event should be dropped.
	Sample(lvl Level) bool
}

// RandomSampler use a PRNG to randomly sample an event out of N events,
// regardless of their level.
type RandomSampler uint32

// Sample implements the Sampler interface.
func (s RandomSampler) Sample(lvl Level) bool {
	if s <= 0 {
		return false
	}
	return rand.Int63n(int64(s)) == 0
}

// BasicSampler is a sampler that will send every Nth event, regardless of
// their level.
type BasicSampler struct {
	N       uint32
	counter uint32
}

// Sample implements the Sampler interface.
func (s *BasicSampler) Sample(lvl Level) bool {
	n := s.N
	if n == 0 {
		return false
	}
	if n == 1 {
		return true
	}
	c := atomic.AddUint32(&s.counter, 1)
	return c%n == 1
}

// BurstSampler lets Burst events pass per Period then pass the decision to
// NextSampler. If NextSampler is not set, all subsequent events are rejected.
type BurstSampler struct {
	// Burst is the maximum number of event per period allowed before calling
	// NextSampler.
	Burst uint32
	// Period defines the burst period. If 0, NextSampler is always called.
	Period time.Duration
	// NextSampler is the sampler used after the burst is reached. If nil,
	// events are always rejected after the burst.
	NextSampler Sampler

	// window is the single atomic owner of the current time window: its
	// deadline and its event count live in one burstWindow reached through a
	// single atomic pointer. Rollover and counting are linearized through the
	// CAS loop in admitBurst, so a boundary crossing can never split the
	// window deadline from its counter and admit more than Burst events.
	window atomic.Pointer[burstWindow]
}

// burstWindow is one rate-limiting period. deadline is fixed for the window
// and is the UnixNano timestamp at which it ends; count is incremented
// atomically and the window creator accounts for event number one.
type burstWindow struct {
	deadline int64
	count    uint32
}

// Sample implements the Sampler interface.
func (s *BurstSampler) Sample(lvl Level) bool {
	if s.Burst > 0 && s.Period > 0 {
		if s.admitBurst() {
			return true
		}
	}
	if s.NextSampler == nil {
		return false
	}
	return s.NextSampler.Sample(lvl)
}

// admitBurst consumes one burst slot for the event's time window and reports
// whether the event is within Burst. The clock is read once per decision so
// that every retry of the CAS loop attributes the event to the same window.
func (s *BurstSampler) admitBurst() bool {
	now := TimestampFunc().UnixNano()
	period := s.Period.Nanoseconds()
	burst := s.Burst
	for {
		current := s.window.Load()
		if current != nil && now < current.deadline {
			// Once the burst is saturated the decision is fixed for the rest
			// of the window; avoid an atomic RMW on every overflow event so
			// contended callers do not ping-pong the counter cache line. The
			// authoritative slot decision below still uses the Add result.
			if atomic.LoadUint32(&current.count) >= burst {
				return false
			}
			count := atomic.AddUint32(&current.count, 1)
			return count <= burst
		}
		next := &burstWindow{deadline: now + period, count: 1}
		if s.window.CompareAndSwap(current, next) {
			return true
		}
	}
}

// LevelSampler applies a different sampler for each level.
type LevelSampler struct {
	TraceSampler, DebugSampler, InfoSampler, WarnSampler, ErrorSampler Sampler
}

func (s LevelSampler) Sample(lvl Level) bool {
	switch lvl {
	case TraceLevel:
		return sampleForLevel(s.TraceSampler, lvl)
	case DebugLevel:
		return sampleForLevel(s.DebugSampler, lvl)
	case InfoLevel:
		return sampleForLevel(s.InfoSampler, lvl)
	case WarnLevel:
		return sampleForLevel(s.WarnSampler, lvl)
	case ErrorLevel:
		return sampleForLevel(s.ErrorSampler, lvl)
	}
	return true
}

// sampleForLevel delegates to the level-specific sampler when one is
// configured. A missing sampler keeps the historical default of accepting
// the event.
func sampleForLevel(sampler Sampler, lvl Level) bool {
	if sampler == nil {
		return true
	}
	return sampler.Sample(lvl)
}
