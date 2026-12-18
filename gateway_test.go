package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func testGateway(t *testing.T) (*gateway, *counterEngine) {
	t.Helper()
	db, err := openDB(t.TempDir() + "/test.db")
	if err != nil {
		t.Fatal(err)
	}
	e := newCounterEngine(db, 1)
	g := newGateway(config{Clients: []clientConfig{{Username: "reader", Password: "secret"}}, Listeners: []listenerConfig{{Name: "one", Upstream: "example.invalid:563", Economics: &economicsConfig{MaxConnections: 1}}}}, db, e, e.record)
	t.Cleanup(func() { g.close(); e.close(); db.Close() })
	return g, e
}
func TestGatewayAuthentication(t *testing.T) {
	g, e := testGateway(t)
	a, b := net.Pipe()
	defer a.Close()
	go g.serve(b)
	r := bufio.NewReader(a)
	read := func(want string) {
		t.Helper()
		line, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, want) {
			t.Fatalf("got %q %v, want %s", line, err, want)
		}
	}
	read("200")
	fmt.Fprint(a, "AUTHINFO USER unconfigured\r\n")
	read("381")
	fmt.Fprint(a, "AUTHINFO PASS wrong\r\n")
	read("481")
	fmt.Fprint(a, "AUTHINFO USER reader\r\n")
	read("381")
	fmt.Fprint(a, "AUTHINFO PASS wrong\r\n")
	read("481")
	fmt.Fprint(a, "AUTHINFO USER reader\r\n")
	read("381")
	fmt.Fprint(a, "AUTHINFO PASS secret\r\n")
	read("281")
	fmt.Fprint(a, "UNSUPPORTED\r\n")
	read("500")
	fmt.Fprint(a, "QUIT\r\n")
	read("205")
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending["entity.gateway.auth.fail.unknown"] != 1 || e.pending["entity.gateway.auth.fail.unconfigured"] != 0 {
		t.Fatal("unexpected unknown client attribution")
	}
	if e.pending["entity.gateway.auth.fail.reader"] != 1 {
		t.Fatalf("expected one gateway auth.fail for reader, got %v", e.pending)
	}
}
func TestGatewayBreakerAndClientCounters(t *testing.T) {
	g, e := testGateway(t)
	p := g.providers[0]
	for i := 0; i < 5; i++ {
		if !p.permit() {
			t.Fatal("premature breaker")
		}
		p.result(false)
	}
	if p.permit() {
		t.Fatal("breaker did not trip")
	}
	p.mu.Lock()
	p.until = time.Now().Add(-time.Second)
	p.mu.Unlock()
	if !p.permit() || p.permit() {
		t.Fatal("half-open must allow one probe")
	}
	p.result(true)
	if !p.permit() {
		t.Fatal("breaker did not recover")
	}
	e.record(attempt{TS: time.Now(), Provider: "one", Client: "reader", Result: "hit", Bytes: 123})
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending["usenet.client.reader.attempts"] != 1 || e.pending["usenet.client.reader.hits"] != 1 || e.pending["usenet.client.reader.bytes"] != 123 {
		t.Fatal("missing client counters", e.pending)
	}
}

func gatewayCommand(t *testing.T, g *gateway, command string) string {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	go g.serve(b)
	r := bufio.NewReader(a)
	r.ReadString('\n')
	fmt.Fprint(a, "AUTHINFO USER reader\r\n")
	r.ReadString('\n')
	fmt.Fprint(a, "AUTHINFO PASS secret\r\n")
	r.ReadString('\n')
	fmt.Fprint(a, command+"\r\n")
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestSweepMissAndErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		miss bool
		want string
	}{{"miss", true, "430"}, {"errors", false, "503"}} {
		t.Run(tc.name, func(t *testing.T) {
			g, _ := testGateway(t)
			p := &provider{cfg: listenerConfig{Name: "two", Upstream: "invalid"}, gw: g, pool: newPool(1), low: map[int]bool{}}
			g.providers = append(g.providers, p)
			if tc.miss {
				a, b := net.Pipe()
				p.pool.reserve("", 0)
				p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
				go func() { defer b.Close(); bufio.NewReader(b).ReadString('\n'); fmt.Fprint(b, "430 No such article\r\n") }()
			}
			if got := gatewayCommand(t, g, "STAT <test@example>"); !strings.HasPrefix(got, tc.want) {
				t.Fatalf("got %q, want %s", got, tc.want)
			}
		})
	}
}

func TestFreshErrorsTripBreaker(t *testing.T) {
	g, _ := testGateway(t)
	p := g.providers[0]
	p.cfg.Upstream = "invalid"
	for i := 0; i < 5; i++ {
		if got := gatewayCommand(t, g, "STAT <test@example>"); !strings.HasPrefix(got, "503") {
			t.Fatal(got)
		}
	}
	if p.failures != 5 || p.permit() {
		t.Fatalf("failures=%d, breaker did not trip", p.failures)
	}
}

func TestIdleExpiry(t *testing.T) {
	g, _ := testGateway(t)
	p := g.providers[0]
	p.cfg.Upstream = "invalid"
	a, b := net.Pipe()
	defer b.Close()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	p.pool.idle[0].idleSince = time.Now().Add(-61 * time.Second)
	if _, err := p.acquire("", time.Second, nil); err == nil {
		t.Fatal("expired connection was reused")
	}
	if len(p.pool.idle) != 0 {
		t.Fatal("expired connection retained")
	}
}

func TestDeadPooledConnectionRetriesFresh(t *testing.T) {
	oldDial := dialUpstream
	dialUpstream = func(address, host string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			fmt.Fprint(b, "200 ready\r\n")
			bufio.NewReader(b).ReadString('\n')
			fmt.Fprint(b, "223 0 <test@example>\r\n")
		}()
		return a, nil
	}
	defer func() { dialUpstream = oldDial }()
	g, e := testGateway(t)
	p := g.providers[0]
	a, b := net.Pipe()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	b.Close()
	if got := gatewayCommand(t, g, "STAT <test@example>"); !strings.HasPrefix(got, "223") {
		t.Fatal(got)
	}
	if p.failures != 0 {
		t.Fatalf("failures = %d", p.failures)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending["usenet.one.errors"] != 0 || e.pending["usenet.one.attempts"] != 1 {
		t.Fatalf("unexpected counters: %v", e.pending)
	}
}

func TestGroupRetryOnDeadPooled(t *testing.T) {
	oldDial := dialUpstream
	dialUpstream = func(address, host string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			fmt.Fprint(b, "200 ready\r\n")
			br := bufio.NewReader(b)
			br.ReadString('\n')
			fmt.Fprint(b, "211 0 1 0 alt.test\r\n")
		}()
		return a, nil
	}
	defer func() { dialUpstream = oldDial }()
	g, _ := testGateway(t)
	p := g.providers[0]
	a, b := net.Pipe()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	b.Close()
	if got := gatewayCommand(t, g, "GROUP alt.test"); !strings.HasPrefix(got, "211") {
		t.Fatalf("GROUP retry: got %q, want 211", got)
	}
	if p.failures != 0 {
		t.Fatalf("failures = %d, want 0", p.failures)
	}
}

func TestRetryThenFreshFailsCountsOnce(t *testing.T) {
	oldDial := dialUpstream
	dialUpstream = func(address, host string) (net.Conn, error) {
		a, b := net.Pipe()
		go func() {
			defer b.Close()
			fmt.Fprint(b, "200 ready\r\n")
			// Close without answering the article command: fresh fetch fails pre-status.
		}()
		return a, nil
	}
	defer func() { dialUpstream = oldDial }()
	g, e := testGateway(t)
	p := g.providers[0]
	a, b := net.Pipe()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	b.Close()
	if got := gatewayCommand(t, g, "STAT <test@example>"); !strings.HasPrefix(got, "503") {
		t.Fatalf("got %q, want 503", got)
	}
	if p.failures != 1 {
		t.Fatalf("failures = %d, want 1", p.failures)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending["usenet.one.attempts"] != 1 || e.pending["usenet.one.errors"] != 1 {
		t.Fatalf("retry-then-fail must count exactly one attempt/error: %v", e.pending)
	}
}

func TestPinnedReusedDeathCountsAttempt(t *testing.T) {
	g, e := testGateway(t)
	p := g.providers[0]
	a, b := net.Pipe()
	p.pool.reserve("", 0)
	p.release(&upstreamConn{Conn: a, r: bufio.NewReader(a)}, true)
	go func() {
		defer b.Close()
		br := bufio.NewReader(b)
		br.ReadString('\n') // GROUP
		fmt.Fprint(b, "211 0 1 0 alt.test\r\n")
		br.ReadString('\n') // STAT 1 -- then close with no reply
	}()
	// Drive one client session: auth, GROUP (pins the reused conn), STAT 1 (conn dies pre-status).
	c1, c2 := net.Pipe()
	defer c1.Close()
	go g.serve(c2)
	r := bufio.NewReader(c1)
	read := func(want string) string {
		t.Helper()
		line, err := r.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, want) {
			t.Fatalf("got %q %v, want prefix %s", line, err, want)
		}
		return line
	}
	read("200")
	fmt.Fprint(c1, "AUTHINFO USER reader\r\n")
	read("381")
	fmt.Fprint(c1, "AUTHINFO PASS secret\r\n")
	read("281")
	fmt.Fprint(c1, "GROUP alt.test\r\n")
	read("211")
	fmt.Fprint(c1, "STAT 1\r\n")
	read("503")
	if p.failures != 1 {
		t.Fatalf("failures = %d, want 1", p.failures)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pending["usenet.one.attempts"] != 1 || e.pending["usenet.one.errors"] != 1 {
		t.Fatalf("pinned reused death must emit exactly one attempt/error (F1): %v", e.pending)
	}
}
