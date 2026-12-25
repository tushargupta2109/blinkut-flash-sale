package gateway

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// limiter allows each key, such as a user, a steady rate plus a short burst. It
// lives in memory, so with several gateways each one would count on its own.
type limiter struct {
	rate  rate.Limit
	burst int

	mu        sync.Mutex
	byKey     map[string]*bucket
	lastSweep time.Time
}

type bucket struct {
	*rate.Limiter
	lastUsed time.Time
}

const forgetAfter = time.Minute

func newLimiter(perSecond float64, burst int) *limiter {
	return &limiter{rate: rate.Limit(perSecond), burst: burst, byKey: make(map[string]*bucket)}
}

func (l *limiter) allow(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.lastSweep) > forgetAfter {
		for k, b := range l.byKey {
			// Only forget a full bucket: dropping any other would hand out a new burst.
			if now.Sub(b.lastUsed) > forgetAfter && b.TokensAt(now) >= float64(l.burst) {
				delete(l.byKey, k)
			}
		}
		l.lastSweep = now
	}
	b := l.byKey[key]
	if b == nil {
		b = &bucket{Limiter: rate.NewLimiter(l.rate, l.burst)}
		l.byKey[key] = b
	}
	b.lastUsed = now
	return b.AllowN(now, 1)
}
