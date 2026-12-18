package main

import (
	"errors"
	"net"
	"sync"
	"time"
)

var errBusy = errors.New("provider pool busy")
var errBenched = errors.New("provider circuit open")

type waiter struct {
	client string
	ready  chan struct{}
	conn   *upstreamConn
}

// The pool owns both idle sockets and reservations (including pending dials).
// A grant removes an idle socket before waking the waiter, so a fresh dial
// can never race another borrower for the same capacity.
type connectionPool struct {
	mu                  sync.Mutex
	limit, used, pinned int
	idle                []*upstreamConn
	active              map[string]int
	queue               []*waiter
	waits, timeouts     int64
	waitTime            time.Duration
}

func newPool(limit int) *connectionPool {
	return &connectionPool{limit: limit, active: make(map[string]int)}
}

func (s *connectionPool) grant(client string) *upstreamConn {
	s.used++
	s.active[client]++
	if n := len(s.idle); n > 0 {
		c := s.idle[n-1]
		s.idle[n-1] = nil
		s.idle = s.idle[:n-1]
		return c
	}
	return nil
}

func (s *connectionPool) reserve(client string, wait time.Duration) (*upstreamConn, error) {
	s.mu.Lock()
	if s.used < s.limit {
		c := s.grant(client)
		s.mu.Unlock()
		return c, nil
	}
	if wait <= 0 {
		s.mu.Unlock()
		return nil, errBusy
	}
	start := time.Now()
	w := &waiter{client: client, ready: make(chan struct{})}
	s.queue = append(s.queue, w)
	s.waits++
	s.mu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-w.ready:
	case <-timer.C:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitTime += time.Since(start)
	select {
	case <-w.ready:
		return w.conn, nil
	default:
		for i, q := range s.queue {
			if q == w {
				s.remove(i)
				break
			}
		}
		return nil, errBusy
	}
}

func (s *connectionPool) remove(i int) {
	copy(s.queue[i:], s.queue[i+1:])
	s.queue[len(s.queue)-1] = nil
	s.queue = s.queue[:len(s.queue)-1]
}

func (s *connectionPool) put(client string, c *upstreamConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c != nil {
		c.idleSince = time.Now()
		s.idle = append(s.idle, c)
	}
	s.used--
	s.active[client]--
	if s.active[client] == 0 {
		delete(s.active, client)
	}
	if len(s.queue) == 0 {
		return
	}
	// Prefer the least represented waiting user. FIFO breaks ties.
	best := 0
	for i, w := range s.queue {
		if s.active[w.client] < s.active[s.queue[best].client] {
			best = i
		}
	}
	w := s.queue[best]
	s.remove(best)
	w.conn = s.grant(w.client)
	close(w.ready)
}

func (s *connectionPool) pin(delta int) {
	s.mu.Lock()
	s.pinned += delta
	s.mu.Unlock()
}

func (s *connectionPool) full() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.used >= s.limit
}

func (p *provider) blocked() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Now().Before(p.until) || p.probe
}

func (p *provider) acquire(client string, wait time.Duration, budget *time.Duration) (*upstreamConn, error) {
	if p.blocked() {
		return nil, errBenched
	}
	start := time.Now()
	c, err := p.pool.reserve(client, wait)
	if budget != nil {
		*budget = max(0, *budget-time.Since(start))
	}
	if err != nil {
		return nil, err
	}
	if !p.permit() {
		p.pool.put(client, c)
		return nil, errBenched
	}
	if c != nil {
		if time.Since(c.idleSince) <= time.Minute {
			c.reused = true
			c.client = client
			return c, nil
		}
		c.Close()
	}
	return p.dial(client)
}

func (p *provider) retry(c *upstreamConn) (*upstreamConn, error) {
	c.Close()
	return p.dial(c.client)
}

func (p *provider) release(c *upstreamConn, reusable bool) {
	client := c.client
	if reusable {
		_ = c.SetDeadline(time.Time{})
	} else {
		c.Close()
		c = nil
	}
	p.pool.put(client, c)
}

// Legacy sessions require a fresh, unauthenticated upstream socket.
func (p *provider) legacy(c net.Conn, serve func()) {
	idle, err := p.pool.reserve("", 15*time.Second)
	if err != nil {
		c.Close()
		return
	}
	if idle != nil {
		idle.Close()
	}
	defer p.pool.put("", nil)
	serve()
}

// A selected newsgroup owns its connection until the session changes
// groups, reauthenticates, disconnects, or loses the upstream.
type groupSession struct {
	p    *provider
	conn *upstreamConn
}

func (s *groupSession) close() {
	if s.conn == nil {
		return
	}
	s.p.pool.pin(-1)
	s.p.release(s.conn, false)
	*s = groupSession{}
}
