package gateway

import (
	"sync"
	"time"
)

// failLimiter is a per-key token bucket charged only on failures: a key
// that has spent its burst is refused until tokens refill.
type failLimiter struct {
	mu    sync.Mutex
	burst float64
	every time.Duration // one token refills per every
	now   func() time.Time
	b     map[string]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

const failLimiterMaxKeys = 4096

func newFailLimiter(burst int, every time.Duration) *failLimiter {
	return &failLimiter{burst: float64(burst), every: every, now: time.Now, b: map[string]*bucket{}}
}

func (l *failLimiter) refill(k string) *bucket {
	now := l.now()
	b, ok := l.b[k]
	if !ok {
		if len(l.b) >= failLimiterMaxKeys {
			l.prune(now)
		}
		b = &bucket{tokens: l.burst, last: now}
		l.b[k] = b
		return b
	}
	b.tokens += float64(now.Sub(b.last)) / float64(l.every)
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.last = now
	return b
}

// prune drops buckets that have refilled completely.
func (l *failLimiter) prune(now time.Time) {
	for k, b := range l.b {
		if b.tokens+float64(now.Sub(b.last))/float64(l.every) >= l.burst {
			delete(l.b, k)
		}
	}
}

// Allow reports whether key may make another attempt.
func (l *failLimiter) Allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.refill(key).tokens >= 1
}

// Fail charges key for a failed attempt.
func (l *failLimiter) Fail(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.refill(key)
	if b.tokens >= 1 {
		b.tokens--
	} else {
		b.tokens = 0
	}
}
