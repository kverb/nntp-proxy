package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testDB(t *testing.T) *counterEngine {
	t.Helper()
	db, err := openDB(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	e := newCounterEngine(db, 1)
	t.Cleanup(func() { e.close(); db.Close() })
	return e
}
func TestCountersAndWindow(t *testing.T) {
	e := testDB(t)
	now := time.Now().UTC()
	for _, x := range []struct{ p, id, r string }{{"a", "<1>", "hit"}, {"b", "<1>", "miss"}, {"a", "<2>", "hit"}, {"b", "<2>", "hit"}, {"b", "<3>", "miss"}, {"a", "<3>", "miss"}} {
		e.record(attempt{TS: now, Provider: x.p, MsgID: x.id, Result: x.r, Bytes: 3})
	}
	e.sweep(now.Add(3 * time.Hour))
	if err := e.flush(now); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := printStats(e.db, 0, 1, &b, now); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "sole-source=1.00; rescue=1.00/2.00 (50.00%)") {
		t.Fatal(b.String())
	}
	var v int64
	if err := e.db.QueryRow(`SELECT value FROM counters WHERE counter='usenet.a.bytes' AND minute=? AND res='m'`, now.Truncate(time.Minute).Format(time.RFC3339)).Scan(&v); err != nil || v != 9 {
		t.Fatalf("bytes %d: %v", v, err)
	}
	e.Inc("test", 2)
	if err := e.flush(now); err != nil {
		t.Fatal(err)
	}
	e.Inc("test", 3)
	if err := e.flush(now); err != nil {
		t.Fatal(err)
	}
	if err := e.db.QueryRow(`SELECT value FROM counters WHERE counter='test'`).Scan(&v); err != nil || v != 5 {
		t.Fatalf("delta %d: %v", v, err)
	}
}
func TestEntityCounters(t *testing.T) {
	e := testDB(t)
	now := time.Now().UTC()
	e.record(attempt{TS: now, Provider: "prov.one", Client: "alice", Result: "hit", Bytes: 100})
	e.record(attempt{TS: now, Provider: "prov.one", Client: "alice", Result: "miss", Bytes: 0})
	e.record(attempt{TS: now, Provider: "prov.one", Client: "bob", Result: "error", Bytes: 7})
	// No client (legacy per-provider path): no entity per-client keys.
	e.record(attempt{TS: now, Provider: "prov.one", Result: "hit", Bytes: 5})
	e.recordAuthFail("alice")
	e.recordAuthFail("")
	e.mu.Lock()
	defer e.mu.Unlock()
	want := map[string]int64{
		"entity.prov.one.requests.hit.alice":  1,
		"entity.prov.one.requests.miss.alice": 1,
		"entity.prov.one.requests.error.bob":  1,
		"entity.prov.one.bytes.down.alice":    100,
		"entity.prov.one.bytes.down.bob":      7,
		"entity.gateway.auth.fail.alice":      1,
		"entity.gateway.auth.fail.unknown":    1,
		// Existing counters unchanged (additive).
		"usenet.client.alice.attempts": 2,
		"usenet.client.alice.hits":     1,
		"usenet.client.alice.bytes":    100,
		"usenet.prov.one.attempts":     4,
		"usenet.prov.one.hits":         2,
		"usenet.prov.one.bytes":        112,
	}
	for k, v := range want {
		if e.pending[k] != v {
			t.Fatalf("pending[%q]=%d want %d (all: %v)", k, e.pending[k], v, e.pending)
		}
	}
	for k := range e.pending {
		if strings.HasPrefix(k, "entity.") && strings.HasSuffix(k, ".") {
			t.Fatalf("entity counter with empty client: %q", k)
		}
	}
}
func TestSampling(t *testing.T) {
	for _, id := range []string{"a", "b", "<123>"} {
		if sampled(id, 0) || !sampled(id, 1) || sampled(id, .5) != sampled(id, .5) {
			t.Fatal(id)
		}
	}
	e := testDB(t)
	e.rate = 0
	e.record(attempt{TS: time.Now(), Provider: "a", MsgID: "x", Result: "hit"})
	if len(e.entries) != 0 || e.pending["usenet.a.attempts"] != 1 {
		t.Fatal(e.pending)
	}
}
func TestCompact(t *testing.T) {
	e := testDB(t)
	now := time.Date(2026, 11, 28, 12, 34, 0, 0, time.UTC)
	for _, x := range []struct {
		t   time.Time
		res string
		v   int
	}{{now.Add(-49 * time.Hour), "m", 2}, {now.Add(-49 * time.Hour).Add(time.Minute), "m", 3}, {now.Add(-91 * 24 * time.Hour), "h", 7}, {now, "m", 11}} {
		if _, err := e.db.Exec(`INSERT INTO counters VALUES('x',?,?,?)`, x.t.Truncate(time.Minute).Format(time.RFC3339), x.res, x.v); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := compact(e.db, now); err != nil {
			t.Fatal(err)
		}
	}
	var total, count int
	if err := e.db.QueryRow(`SELECT sum(value),count(*) FROM counters WHERE counter='x'`).Scan(&total, &count); err != nil || total != 23 || count != 3 {
		t.Fatalf("%d %d %v", total, count, err)
	}
}
func TestFlushFailureRetains(t *testing.T) {
	e := testDB(t)
	if _, err := e.db.Exec(`DROP TABLE counters`); err != nil {
		t.Fatal(err)
	}
	e.Inc("x", 4)
	if e.flush(time.Now()) == nil {
		t.Fatal("expected failure")
	}
	if _, err := e.db.Exec(`CREATE TABLE counters(counter TEXT, minute TEXT, res TEXT, value INTEGER, PRIMARY KEY(counter,minute,res))`); err != nil {
		t.Fatal(err)
	}
	if err := e.flush(time.Now()); err != nil {
		t.Fatal(err)
	}
	var v int
	if err := e.db.QueryRow(`SELECT value FROM counters WHERE counter='x'`).Scan(&v); err != nil || v != 4 {
		t.Fatal(v, err)
	}
}

func TestEconomicsReport(t *testing.T) {
	e := testDB(t)
	now := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	for _, row := range []struct {
		name, date, res string
		value           int64
	}{
		{"block", "2026-11-20T00:00:00Z", "d", 140},
		{"block", "2026-11-29T00:00:00Z", "h", 140},
		{"unlimited", "2026-11-29T00:00:00Z", "m", 1000000000},
	} {
		if _, err := e.db.Exec(`INSERT INTO counters VALUES(?,?,?,?)`, "usenet."+row.name+".bytes", row.date, row.res, row.value); err != nil {
			t.Fatal(err)
		}
	}
	listeners := []listenerConfig{
		{Name: "block", Economics: &economicsConfig{Type: "block", BlockTotalBytes: 1000, BlockUsedBaselineBytes: 100, BlockStartedAt: "2026-11-01"}},
		{Name: "unlimited", Economics: &economicsConfig{Type: "unlimited", PriceCents: 1200, Currency: "USD", TermMonths: 12, RenewsAt: "2026-12-10"}},
		{Name: "free"},
	}
	var out bytes.Buffer
	if err := printStatsWithEconomics(e.db, 1, 1, &out, now, listeners); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"consumed bytes=380 remaining bytes=620 used=38.00%", "average burn bytes/day=20.00", "projected exhaustion=2026-12-31", "last 30 days bytes=1000000000", "days until renewal=10", "effective cost per GB=USD 12.0000"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "free cost:") {
		t.Fatal(out.String())
	}
}
