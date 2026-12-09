package goqueue

import (
	"math"
	"math/rand/v2"
	"time"
)

// BackoffFunc returns how long to wait before the next attempt. attempt is the
// number of attempts already made (1 after the first failure).
type BackoffFunc func(attempt int) time.Duration

// ExponentialBackoff returns base * 2^(attempt-1), capped at max, with up to
// ±jitter (a fraction, e.g. 0.2) of random spread so that many jobs failing
// together do not retry in lockstep.
func ExponentialBackoff(base, max time.Duration, jitter float64) BackoffFunc {
	if jitter < 0 {
		jitter = 0
	}
	if jitter > 1 {
		jitter = 1
	}
	return func(attempt int) time.Duration {
		if attempt < 1 {
			attempt = 1
		}
		// Clamp the exponent so the float math cannot overflow.
		exp := math.Min(float64(attempt-1), 62)
		d := float64(base) * math.Pow(2, exp)
		if d > float64(max) {
			d = float64(max)
		}
		if jitter > 0 {
			spread := d * jitter
			d = d - spread + rand.Float64()*2*spread
		}
		if d < 0 {
			d = 0
		}
		return time.Duration(d)
	}
}

// DefaultBackoff waits 1s, 2s, 4s, ... up to 1h, with 20% jitter.
var DefaultBackoff = ExponentialBackoff(time.Second, time.Hour, 0.2)
