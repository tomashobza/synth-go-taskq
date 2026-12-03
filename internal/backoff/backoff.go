// Package backoff computes retry delays.
package backoff

import (
	"math"
	"math/rand/v2"
	"time"
)

// Policy is exponential backoff with jitter: the delay for attempt n is
// Base*Factor^(n-1), capped at Max, then randomized by ±Jitter.
type Policy struct {
	Base   time.Duration
	Max    time.Duration
	Factor float64
	// Jitter is the fraction of the delay to randomize, in [0, 1]. Jitter
	// spreads retries of jobs that failed together (e.g. a downstream outage).
	Jitter float64
	// Rand returns a float in [0, 1); nil uses math/rand/v2.
	Rand func() float64
}

// Default is used when the caller does not configure a policy.
var Default = Policy{Base: time.Second, Max: time.Hour, Factor: 2, Jitter: 0.2}

// Delay returns the wait before the next try after attempt (1-based) failed.
func (p Policy) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	factor := p.Factor
	if factor < 1 {
		factor = 2
	}
	d := float64(p.Base) * math.Pow(factor, float64(attempt-1))
	if p.Max > 0 && (d > float64(p.Max) || math.IsInf(d, 0) || math.IsNaN(d)) {
		d = float64(p.Max)
	}
	j := math.Min(math.Max(p.Jitter, 0), 1)
	if j > 0 {
		r := p.Rand
		if r == nil {
			r = rand.Float64
		}
		d *= 1 - j + 2*j*r()
	}
	if d > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}
