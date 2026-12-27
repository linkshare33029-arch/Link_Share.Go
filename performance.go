package main

import (
	"context"
	"log"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Keep Telegram responsible for redelivery while the update is only in RAM
// waiting for a worker. Duplicate HTTP requests share the same claim.
func (w *updateWindow) awaitClaim(request, root context.Context, id int64) bool {
	w.mu.Lock()
	ready := w.queued[id]
	w.mu.Unlock()
	if ready == nil {
		return true
	}
	select {
	case <-ready:
		return true
	case <-request.Done():
	case <-root.Done():
	}
	return false
}

func (w *updateWindow) claim(id int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ready := w.queued[id]; ready != nil {
		delete(w.queued, id)
		close(ready)
	}
}

// Coalesce simultaneous health probes. Never cache a failed database check.
type healthCache struct {
	mu   sync.Mutex
	last time.Time
}

func (h *healthCache) check(ctx context.Context, ping func(context.Context) error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if time.Since(h.last) < 30*time.Second {
		return nil
	}
	if err := ping(ctx); err != nil {
		return err
	}
	h.last = time.Now()
	return nil
}

// Count successful socket writes including TLS, excluding IP/TCP headers.
// These totals include admin and background operations on the same clients.
type countingDialer struct {
	dialer  *net.Dialer
	counter *atomic.Int64
}

func measureDial(d *net.Dialer, counter *atomic.Int64) *countingDialer {
	return &countingDialer{dialer: d, counter: counter}
}

func (d *countingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return &countedConn{Conn: conn, counter: d.counter}, nil
}

type countedConn struct {
	net.Conn
	counter *atomic.Int64
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.counter.Add(int64(n))
	return n, err
}

var telegramBytes, mongoBytes, revokeTime, revokeCalls atomic.Int64
var linkStats deliveryStats

type deliveryStats struct {
	mu      sync.Mutex
	count   int
	invites time.Duration
	times   [100]time.Duration
}

// Emit only aggregate measurements, without timers, chat IDs or invite URLs.
func (s *deliveryStats) record(invite, total time.Duration) {
	s.mu.Lock()
	s.invites += invite
	s.times[s.count] = total
	s.count++
	if s.count < len(s.times) {
		s.mu.Unlock()
		return
	}
	sample, invites := s.times, s.invites
	s.count, s.invites = 0, 0
	s.mu.Unlock()
	slices.Sort(sample[:])
	log.Printf("links=100 invite_avg_us=%d delivery_p50_us=%d delivery_p95_us=%d telegram_bytes_total=%d mongo_bytes_total=%d revoke_calls_total=%d revoke_us_total=%d",
		invites.Microseconds()/100, sample[49].Microseconds(), sample[94].Microseconds(),
		telegramBytes.Load(), mongoBytes.Load(), revokeCalls.Load(), revokeTime.Load())
}
