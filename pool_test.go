package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForQueue(t *testing.T, s *connectionPool, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		count := len(s.queue)
		s.mu.Unlock()
		if count == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("queue did not reach %d", n)
}

func TestGatewayTwoClientsShareFifty(t *testing.T) {
	g, _ := testGateway(t)
	p := g.providers[0]
	s := p.pool
	s.limit = 50
	g.cfg.Clients = append(g.cfg.Clients, clientConfig{Username: "second", Password: "secret"})
	var dials atomic.Int64
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	old := dialUpstream
	var wg sync.WaitGroup
	defer func() { unblock(); wg.Wait(); dialUpstream = old }()
	dialUpstream = func(address, host string) (net.Conn, error) {
		dials.Add(1)
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			fmt.Fprint(b, "200 ready\r\n")
			r := bufio.NewScanner(b)
			for r.Scan() {
				<-release
				fmt.Fprint(b, "223 0 <x>\r\n")
			}
		}()
		return a, nil
	}
	for _, user := range []string{"reader", "second"} {
		for range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				a, b := net.Pipe()
				defer a.Close()
				a.SetDeadline(time.Now().Add(8 * time.Second))
				go g.serve(b)
				r := bufio.NewReader(a)
				for _, step := range [][2]string{{"", "200"}, {"AUTHINFO USER " + user, "381"}, {"AUTHINFO PASS secret", "281"}, {"STAT <x>", "223"}, {"QUIT", "205"}} {
					if step[0] != "" {
						fmt.Fprint(a, step[0]+"\r\n")
					}
					line, err := r.ReadString('\n')
					if err != nil || !strings.HasPrefix(line, step[1]) {
						t.Errorf("%s got %q %v", step[0], line, err)
						return
					}
				}
			}()
		}
	}
	waitForQueue(t, s, 14)
	s.mu.Lock()
	if s.used != 50 {
		t.Errorf("used=%d", s.used)
	}
	s.mu.Unlock()
	unblock()
	wg.Wait()
	if dials.Load() != 50 || s.used != 0 || len(s.idle) != 50 || s.timeouts != 0 {
		t.Fatalf("dials=%d used=%d idle=%d timeouts=%d", dials.Load(), s.used, len(s.idle), s.timeouts)
	}
}

func TestFairGrantAndTimeout(t *testing.T) {
	s := newPool(2)
	s.reserve("a", 0)
	s.reserve("a", 0)
	granted := make(chan string, 2)
	for i, user := range []string{"a", "b"} {
		go func() {
			if _, err := s.reserve(user, time.Second); err == nil {
				granted <- user
			}
		}()
		waitForQueue(t, s, i+1)
	}
	s.put("a", nil)
	select {
	case got := <-granted:
		if got != "b" {
			t.Fatal(got)
		}
	case <-time.After(time.Second):
		t.Fatal("no grant")
	}
	s.put("a", nil)
	select {
	case got := <-granted:
		if got != "a" {
			t.Fatal(got)
		}
	case <-time.After(time.Second):
		t.Fatal("no grant")
	}
	if _, err := s.reserve("c", time.Millisecond); err != errBusy {
		t.Fatal(err)
	}
	s.put("a", nil)
	s.put("b", nil)
	if s.used != 0 || len(s.queue) != 0 {
		t.Fatal("leaked reservation")
	}
}

func TestContentionDoesNotBench(t *testing.T) {
	g, e := testGateway(t)
	p := g.providers[0]
	p.pool.reserve("a", 0)
	defer p.pool.put("a", nil)
	for range 6 {
		budget := time.Millisecond
		_, _, err := choose([]route{{p: p}}, "b", &budget, true)
		if err != errBusy {
			t.Fatal(err)
		}
	}
	if p.failures != 0 || p.down || !p.permit() || p.pool.timeouts != 6 || len(e.pending) != 0 {
		t.Fatal("contention counted as failure")
	}
}

func TestOverflowCost(t *testing.T) {
	base := route{timing: timing{hit: 100 * time.Millisecond}}
	alt := route{h: history{hits: 10, total: 100}, timing: timing{hit: 100 * time.Millisecond, miss: 50 * time.Millisecond}}
	if got := overflowDelay(base, alt); got != 450*time.Millisecond {
		t.Fatal(got)
	}
	alt.h.firstHits = 99
	alt.h.firstTotal = 100
	if got := overflowDelay(base, alt); got != 10*time.Millisecond {
		t.Fatal(got)
	}
}

func TestSameBackboneOverflowMissReturnsToPrimary(t *testing.T) {
	g, _ := testGateway(t)
	primary := g.providers[0]
	primary.history["unknown"] = history{hits: 100, total: 100}
	primary.cfg.Economics.Backbone = "shared"
	alt := recoveryProvider("alt", "shared")
	alt.gw = g
	alt.loadHistory()
	alt.history["unknown"] = history{hits: 99, total: 100}
	g.providers = append(g.providers, alt)
	primary.pool.reserve("busy", 0)
	a, b := net.Pipe()
	defer b.Close()
	u := &upstreamConn{client: "busy", Conn: a, r: bufio.NewReader(a)}
	go func() { bufio.NewReader(b).ReadString('\n'); fmt.Fprint(b, "223 0 <x>\r\n") }()
	x, y := net.Pipe()
	alt.pool.reserve("", 0)
	alt.release(&upstreamConn{Conn: x, r: bufio.NewReader(x)}, true)
	go func() {
		defer y.Close()
		bufio.NewReader(y).ReadString('\n')
		primary.release(u, true)
		fmt.Fprint(y, "430 missing\r\n")
	}()
	if got := gatewayCommand(t, g, "STAT <x>"); !strings.HasPrefix(got, "223") {
		t.Fatal(got)
	}
	if alt.history["unknown"].firstTotal != 1 || primary.history["unknown"].firstTotal != 0 {
		t.Fatal("wrong first choice")
	}
	if primary.recovery[recoveryKey{alt, "unknown"}] != (recoveryCounts{1, 1}) || len(alt.recovery) != 0 {
		t.Fatal("expected only the overflow miss to produce recovery evidence")
	}
}

func TestBlockOnlyAfterCleanMiss(t *testing.T) {
	for _, benched := range []bool{true, false} {
		g, _ := testGateway(t)
		p := g.providers[0]
		block := &provider{gw: g, cfg: listenerConfig{Name: "block", Economics: &economicsConfig{Type: "block"}}, pool: newPool(1)}
		block.loadHistory()
		g.providers = append(g.providers, block)
		if benched {
			for range 5 {
				p.result(false)
			}
		}
		for _, target := range g.providers {
			if target == p && benched {
				continue
			}
			a, b := net.Pipe()
			target.pool.reserve("", 0)
			target.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
			go func() {
				defer b.Close()
				if _, err := bufio.NewReader(b).ReadString('\n'); err != nil {
					return
				}
				if target == p {
					fmt.Fprint(b, "430 missing\r\n")
				} else {
					fmt.Fprint(b, "223 0 <x>\r\n")
				}
			}()
		}
		got := gatewayCommand(t, g, "STAT <x>")
		if benched && (!strings.HasPrefix(got, "503") || block.history["unknown"].total != 0) {
			t.Fatal(got)
		}
		if !benched && !strings.HasPrefix(got, "223") {
			t.Fatal(got)
		}
	}
}

func TestAccountLimitIncludesLegacy(t *testing.T) {
	base, e := testGateway(t)
	cfg := base.cfg
	l := cfg.Listeners[0]
	l.Name = "alias"
	l.Economics = &economicsConfig{MaxConnections: 2}
	cfg.Listeners = append(cfg.Listeners, l)
	g := newGateway(cfg, base.db, e, e.record)
	defer g.close()
	s := g.providers[0].pool
	if s != g.providers[1].pool || s.limit != 1 {
		t.Fatal("expected one shared slot")
	}
	a, b := net.Pipe()
	defer b.Close()
	s.reserve("", 0)
	s.put("", &upstreamConn{Conn: a})
	x, y := net.Pipe()
	defer x.Close()
	defer y.Close()
	g.providers[1].legacy(x, func() {
		if _, err := s.reserve("gateway", 0); err != errBusy {
			t.Fatal("legacy exceeded cap")
		}
		b.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := b.Read(make([]byte, 1)); err == nil {
			t.Fatal("idle socket still open")
		} else if n, ok := err.(net.Error); ok && n.Timeout() {
			t.Fatal(err)
		}
	})
	if s.used != 0 || len(s.idle) != 0 {
		t.Fatal("legacy leaked capacity")
	}
}

func TestGroupUsesPinnedSocketByID(t *testing.T) {
	g, _ := testGateway(t)
	p := g.providers[0]
	a, b := net.Pipe()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	go func() {
		defer b.Close()
		r := bufio.NewReader(b)
		for _, response := range []string{"211 group", "223 0 <x>", "223 1 <y>"} {
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			fmt.Fprint(b, response+"\r\n")
		}
	}()
	x, y := net.Pipe()
	defer x.Close()
	x.SetDeadline(time.Now().Add(2 * time.Second))
	done := make(chan struct{})
	go func() { defer close(done); g.serve(y) }()
	r := bufio.NewReader(x)
	for _, step := range [][2]string{{"", "200"}, {"AUTHINFO USER reader", "381"}, {"AUTHINFO PASS secret", "281"}, {"GROUP test", "211"}, {"STAT <x>", "223 0"}, {"STAT 1", "223 1"}, {"QUIT", "205"}} {
		if step[0] != "" {
			fmt.Fprint(x, step[0]+"\r\n")
		}
		line, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, step[1]) {
			t.Fatalf("%s got %q %v", step[0], line, err)
		}
	}
	<-done
	if p.pool.used != 0 || p.pool.pinned != 0 || p.pool.waits != 0 {
		t.Fatal("unexpected pin accounting")
	}
}
