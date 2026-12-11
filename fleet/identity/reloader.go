package identity

import (
	"crypto/tls"
	"errors"
	"os"
	"sync"
	"time"
)

// reloadCheckInterval bounds how often the files' mtimes are examined.
const reloadCheckInterval = 60 * time.Second

// Reloader serves the current identity to TLS handshakes. It re-reads the
// files when their modification time or size changes, checking at most once
// per minute, and immediately on Reload. A file pair that fails to load (for
// example while a Save is between its two renames) leaves the previous
// identity in service.
type Reloader struct {
	st       *Store
	interval time.Duration
	now      func() time.Time

	mu        sync.Mutex
	cur       *Identity
	stamp     fileStamp
	lastCheck time.Time
}

type fileStamp struct {
	keyMod, certMod   time.Time
	keySize, certSize int64
}

// NewReloader returns a Reloader for st. It does not read the files until the
// first Reload or Current call.
func NewReloader(st *Store) *Reloader {
	return &Reloader{st: st, interval: reloadCheckInterval, now: time.Now}
}

// Reload re-reads the identity now. On error the previous identity, if any,
// stays in service and the error is returned.
func (r *Reloader) Reload() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reloadLocked()
}

func (r *Reloader) reloadLocked() error {
	r.lastCheck = r.now()
	stamp, err := r.statLocked()
	if err != nil {
		return err
	}
	id, err := r.st.Load()
	if err != nil {
		return err
	}
	r.cur, r.stamp = id, stamp
	return nil
}

func (r *Reloader) statLocked() (fileStamp, error) {
	k, err := os.Stat(r.st.keyPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fileStamp{}, ErrNotEnrolled
		}
		return fileStamp{}, err
	}
	c, err := os.Stat(r.st.certPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fileStamp{}, ErrNotEnrolled
		}
		return fileStamp{}, err
	}
	return fileStamp{keyMod: k.ModTime(), certMod: c.ModTime(), keySize: k.Size(), certSize: c.Size()}, nil
}

// Current returns the identity in service, re-reading the files first when
// the check interval has passed and they changed.
func (r *Reloader) Current() (*Identity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur == nil {
		if err := r.reloadLocked(); err != nil {
			return nil, err
		}
		return r.cur, nil
	}
	if r.now().Sub(r.lastCheck) >= r.interval {
		r.lastCheck = r.now()
		if stamp, err := r.statLocked(); err == nil && stamp != r.stamp {
			_ = r.reloadLocked() // keep the previous identity on failure
		}
	}
	return r.cur, nil
}

// Refresh is Current without the check interval: it re-reads the files now if
// they changed since they were last read. A pair that fails to load leaves the
// previous identity in service.
func (r *Reloader) Refresh() (*Identity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur == nil {
		if err := r.reloadLocked(); err != nil {
			return nil, err
		}
		return r.cur, nil
	}
	r.lastCheck = r.now()
	if stamp, err := r.statLocked(); err == nil && stamp != r.stamp {
		_ = r.reloadLocked() // keep the previous identity on failure
	}
	return r.cur, nil
}

// GetClientCertificate implements tls.Config.GetClientCertificate.
func (r *Reloader) GetClientCertificate(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
	id, err := r.Current()
	if err != nil {
		return nil, err
	}
	return &id.Cert, nil
}
