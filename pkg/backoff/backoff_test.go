package backoff_test

import (
	"testing"
	"time"

	"github.com/synthetics/go-taskq/pkg/backoff"
)

func TestDelayGrowsExponentiallyAndCaps(t *testing.T) {
	p := backoff.Policy{Base: time.Second, Max: time.Minute, Factor: 2}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for i, w := range want {
		if got := p.Delay(i + 1); got != w {
			t.Errorf("attempt %d: got %v, want %v", i+1, got, w)
		}
	}
}

func TestDelayHandlesHugeAttempts(t *testing.T) {
	p := backoff.Policy{Base: time.Second, Max: time.Hour, Factor: 2}
	if got := p.Delay(100_000); got != time.Hour {
		t.Fatalf("got %v, want cap", got)
	}
	uncapped := backoff.Policy{Base: time.Second, Factor: 10}
	if got := uncapped.Delay(1000); got <= 0 {
		t.Fatalf("overflowed to %v", got)
	}
}

func TestJitterStaysInBand(t *testing.T) {
	for _, r := range []float64{0, 0.5, 0.999999} {
		p := backoff.Policy{Base: 10 * time.Second, Factor: 2, Jitter: 0.2, Rand: func() float64 { return r }}
		got := p.Delay(1)
		if got < 8*time.Second || got > 12*time.Second {
			t.Errorf("rand=%v: %v outside ±20%%", r, got)
		}
	}
	p := backoff.Policy{Base: 10 * time.Second, Factor: 2, Jitter: 0.2, Rand: func() float64 { return 0.5 }}
	if got := p.Delay(1); got != 10*time.Second {
		t.Fatalf("midpoint jitter should be neutral, got %v", got)
	}
}

func TestDefaultsForBadInput(t *testing.T) {
	p := backoff.Policy{Base: time.Second, Factor: 0.5, Jitter: 5, Rand: func() float64 { return 0 }}
	// Factor < 1 falls back to 2; jitter is clamped to 1, so rand=0 gives 0.
	if got := p.Delay(0); got != 0 {
		t.Fatalf("got %v", got)
	}
	p.Jitter = 0
	if got := p.Delay(3); got != 4*time.Second {
		t.Fatalf("factor fallback: got %v", got)
	}
	jittered := backoff.Default.Delay(1)
	if jittered < 800*time.Millisecond || jittered > 1200*time.Millisecond {
		t.Fatalf("default policy first delay %v", jittered)
	}
}
