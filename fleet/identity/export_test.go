package identity

import "time"

// NewReloaderForTest returns a Reloader with an injected clock.
func NewReloaderForTest(st *Store, now func() time.Time) *Reloader {
	r := NewReloader(st)
	r.now = now
	return r
}
