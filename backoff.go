package pgq

import (
	"math"
	"math/rand"
	"time"
)

const (
	backoffBase   = time.Second
	backoffMax    = time.Hour
	backoffJitter = 0.2
)

// defaultBackoff computes the delay before retrying a job after the given
// attempt: min(base * 2^(attempt-1), max), plus up to 20% random jitter.
// The jitter matters because without it, a thousand jobs that failed
// together (say, one external API went down) would all retry in the exact
// same second and hammer it again.
func defaultBackoff(attempt int) time.Duration {
	d := float64(backoffBase) * math.Pow(2, float64(attempt-1))
	if d > float64(backoffMax) {
		d = float64(backoffMax)
	}
	jitter := rand.Float64() * backoffJitter * d
	return time.Duration(d + jitter)
}
