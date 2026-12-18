package main

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func recoveryProvider(name, backbone string) *provider {
	return &provider{cfg: listenerConfig{Name: name, Economics: &economicsConfig{Backbone: backbone}}, pool: newPool(1)}
}

func TestBackboneRecoveryOrder(t *testing.T) {
	a := recoveryProvider("a", "Alpha")
	b := recoveryProvider("b", " alpha ")
	c := recoveryProvider("c", "Beta")
	d := recoveryProvider("d", "Gamma")
	unknown := recoveryProvider("unknown", "")
	missing := &provider{}
	if recoveryPrior(unknown, missing) != .25 || recoveryPrior(a, unknown) != .25 {
		t.Fatal("empty labels treated as shared")
	}
	if recoveryPrior(a, b) != .05 {
		t.Fatal("backbone normalization")
	}
	rs := []route{{p: b}, {p: c}, {p: d}}
	selectRecovery(rs, []*provider{a}, "unknown", nil, false)
	if rs[0].p != c || rs[1].p != b {
		t.Fatal("expected independent provider first, same backbone retained")
	}
	selectRecovery(rs[1:], []*provider{a, c}, "unknown", nil, false)
	if rs[1].p != d {
		t.Fatal("forgot first miss")
	}
	b.addRecovery(a, "unknown", recoveryCounts{95, 100})
	selectRecovery(rs, []*provider{a}, "unknown", nil, false)
	if rs[0].p != b {
		t.Fatal("observations did not override prior")
	}
	if a.recoveryProbability([]*provider{b}, "unknown") != .05 {
		t.Fatal("evidence applied in reverse")
	}
	b.addRecovery(a, "0-7d", recoveryCounts{0, 100})
	selectRecovery(rs, []*provider{a}, "0-7d", nil, false)
	if rs[0].p != c {
		t.Fatal("age-specific evidence ignored")
	}
}

func TestRecoveryTimeAndCapacity(t *testing.T) {
	a := recoveryProvider("a", "a")
	b := recoveryProvider("b", "b")
	c := recoveryProvider("c", "c")
	rs := []route{{p: b, timing: timing{time.Second, time.Second}}, {p: c}}
	selectRecovery(rs, []*provider{a}, "unknown", nil, false)
	if rs[0].p != c {
		t.Fatal("latency ignored")
	}
	c.pool.reserve("reader", 0)
	c.pool.pin(1)
	selectRecovery(rs, []*provider{a}, "unknown", nil, false)
	if rs[0].p != b {
		t.Fatal("full pinned pool preferred")
	}
	selectRecovery(rs, []*provider{a}, "unknown", c, false)
	if rs[0].p != c {
		t.Fatal("own pinned session should be usable")
	}
	c.pool.pin(-1)
	c.pool.put("reader", nil)
}

func TestExplorationStaysWithinTier(t *testing.T) {
	a := recoveryProvider("a", "a")
	b := recoveryProvider("b", "a")
	c := recoveryProvider("c", "b")
	block := recoveryProvider("paid", "c")
	block.cfg.Economics.Type = "block"
	c.until = time.Now().Add(time.Minute)
	rs := []route{{p: c}, {p: b}, {p: block}}
	for _, explore := range []bool{false, true} {
		selectRecovery(rs, []*provider{a}, "unknown", nil, explore)
		if rs[0].p != b || rs[2].p != block {
			t.Fatal("selected blocked or metered provider")
		}
	}
	c.until = time.Time{}
	preferIndependent(rs, a)
	if rs[0].p != c {
		t.Fatal("failed to avoid shared outage")
	}
}

func TestRecoveryPersistence(t *testing.T) {
	base, e := testGateway(t)
	cfg := base.cfg
	other := cfg.Listeners[0]
	other.Name = "two/after/three"
	cfg.Listeners = append(cfg.Listeners, other)
	g := newGateway(cfg, base.db, e, e.record)
	a, b := g.providers[0], g.providers[1]
	b.observeRecovery([]*provider{a}, "unknown", true)
	b.observeRecovery([]*provider{a}, "unknown", false)
	b.observeRecovery([]*provider{a}, "0-7d", true)
	g.close()
	if err := e.flush(time.Now()); err != nil {
		t.Fatal(err)
	}
	g = newGateway(cfg, base.db, e, e.record)
	defer g.close()
	a, b = g.providers[0], g.providers[1]
	if b.recovery[recoveryKey{a, "unknown"}] != (recoveryCounts{1, 2}) || b.recovery[recoveryKey{a, ""}] != (recoveryCounts{2, 3}) || len(a.recovery) > 0 {
		t.Fatalf("restored %v", b.recovery)
	}
}

func TestRecoveryRecordsOnlyCleanArticleResults(t *testing.T) {
	g, _ := testGateway(t)
	a := g.providers[0]
	bad := recoveryProvider("bad", "")
	b := recoveryProvider("b", "")
	c := recoveryProvider("c", "")
	for _, p := range []*provider{bad, b, c} {
		p.gw = g
		p.loadHistory()
		g.providers = append(g.providers, p)
	}
	// Every healthy provider misses. Exploration may change the order, but
	// three actual misses must yield exactly three directional observations.
	for _, p := range []*provider{a, b, c} {
		x, y := net.Pipe()
		p.pool.reserve("", 0)
		p.release(&upstreamConn{Conn: x, r: bufio.NewReader(x)}, true)
		go func() { defer y.Close(); bufio.NewReader(y).ReadString('\n'); fmt.Fprint(y, "430 missing\r\n") }()
	}
	if got := gatewayCommand(t, g, "STAT <x>"); !strings.HasPrefix(got, "430") {
		t.Fatal(got)
	}
	var count int64
	for _, p := range g.providers {
		for key, n := range p.recovery {
			if key.missed == bad || p == bad || n.hits != 0 {
				t.Fatal("error counted as recovery data")
			}
			if key.bucket == "unknown" {
				count += n.attempts
			}
		}
	}
	if count != 3 || bad.failures != 1 {
		t.Fatalf("observations=%d failures=%d", count, bad.failures)
	}
}
