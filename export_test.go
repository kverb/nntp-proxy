package main

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testExportToken = "unit-test-token"

func setupExportTest(t *testing.T) *exportServer {
	t.Helper()
	db, err := openDB(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	now := time.Now().UTC().Truncate(time.Minute)
	recent := now.Add(-time.Hour).Format(time.RFC3339)
	old := now.Add(-72 * time.Hour).Format(time.RFC3339)
	inserts := []struct {
		c, m string
		v    int64
	}{
		{"usenet.client.alice.attempts", recent, 42},
		{"usenet.client.alice.hits", recent, 40},
		{"usenet.client.alice.bytes", recent, 12345},
		{"usenet.provider-one.attempts", recent, 42},
		{"usenet.provider-one.hits", recent, 40},
		{"usenet.provider-one.bytes", recent, 12345},
		{"usenet.provider-one.attempts", old, 999},
	}
	for _, in := range inserts {
		if _, err := db.Exec(`INSERT INTO counters(counter,minute,res,value) VALUES(?,?,'m',?)`, in.c, in.m, in.v); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO events(ts,kind,provider,detail) VALUES(?,?,?,?)`, now.Format(time.RFC3339), "breaker_open", "provider-one", "test detail"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO gateway_status VALUES(?,?,?,?)`, "provider-one", "ok", "closed", 2); err != nil {
		t.Fatal(err)
	}
	return newExportServer(db, testExportToken, 3)
}

func doReq(t *testing.T, s *exportServer, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	s.handler().ServeHTTP(rec, req)
	return rec
}

func TestExportAuthRequired(t *testing.T) {
	s := setupExportTest(t)
	for _, path := range []string{"/export", "/metrics", "/health"} {
		if rec := doReq(t, s, path, ""); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s without token: got %d want 401", path, rec.Code)
		}
		if rec := doReq(t, s, path, "wrong"); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s with wrong token: got %d want 401", path, rec.Code)
		}
		if rec := doReq(t, s, path, testExportToken); rec.Code != http.StatusOK {
			t.Fatalf("%s with token: got %d want 200", path, rec.Code)
		}
	}
}

func TestExportShape(t *testing.T) {
	s := setupExportTest(t)
	rec := doReq(t, s, "/export", testExportToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d", rec.Code)
	}
	var doc exportDoc
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.GatewayID == "" || doc.ExportedAt == "" {
		t.Fatalf("missing gateway_id/exported_at: %+v", doc)
	}
	found := false
	for _, c := range doc.Counters {
		if c.Counter == "usenet.client.alice.attempts" && c.Value == 42 && c.Res == "m" && c.Minute != "" {
			found = true
		}
		if c.Value == 999 {
			t.Fatalf("old counter row should be excluded: %+v", c)
		}
	}
	if !found {
		t.Fatalf("recent counter not found in %d rows", len(doc.Counters))
	}
	if len(doc.Events) != 1 || doc.Events[0].RowID == 0 || doc.Events[0].Kind != "breaker_open" {
		t.Fatalf("events: %+v", doc.Events)
	}
	if len(doc.GatewayStatus) != 1 || doc.GatewayStatus[0].Provider != "provider-one" || doc.GatewayStatus[0].PoolInUse != 2 {
		t.Fatalf("gateway_status: %+v", doc.GatewayStatus)
	}
}

func TestExportEconomicsAndEntityCounters(t *testing.T) {
	s := setupExportTest(t)
	engine := newCounterEngine(s.db, 0)
	defer engine.close()
	for _, result := range []string{"hit", "miss", "error"} {
		a := attempt{TS: time.Now(), Provider: "provider-one", Client: "alice", Result: result}
		if result == "hit" {
			a.Bytes = 12345
		}
		engine.record(a)
	}
	engine.recordAuthFail("alice")
	if err := engine.flush(time.Now()); err != nil {
		t.Fatal(err)
	}
	s.economics = economicsForExport([]listenerConfig{
		{Name: "provider-one", Username: "must-not-leak", Password: "must-not-leak", Upstream: "news.example.invalid:563",
			Economics: &economicsConfig{Type: "block", PriceCents: 5000, Currency: "USD", BlockTotalBytes: 1000, BlockStartedAt: "2026-11-01", MaxConnections: 20, Backbone: "example"}},
		{Name: "provider-two"}, // no economics: nulls + default pool cap
	})
	rec := doReq(t, s, "/export", testExportToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "must-not-leak") || strings.Contains(body, "news.example.invalid") || strings.Contains(body, "username") || strings.Contains(body, "password") {
		t.Fatalf("export leaked non-economics config: %s", body)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"gateway_id", "exported_at", "counters", "events", "gateway_status", "economics"} {
		if _, ok := raw[key]; !ok {
			t.Fatalf("export missing key %q", key)
		}
	}
	var doc exportDoc
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int64{}
	for _, c := range doc.Counters {
		seen[c.Counter] += c.Value
	}
	for k, v := range map[string]int64{
		"entity.provider-one.requests.hit.alice":   1,
		"entity.provider-one.requests.miss.alice":  1,
		"entity.provider-one.requests.error.alice": 1,
		"entity.provider-one.bytes.down.alice":     12345,
		"entity.gateway.auth.fail.alice":           1,
		"usenet.client.alice.attempts":             45, // 42 existing plus three new attempts
	} {
		if seen[k] != v {
			t.Fatalf("counters[%q]=%d want %d", k, seen[k], v)
		}
	}
	eco, ok := doc.Economics["provider-one"]
	if !ok || eco.Type == nil || *eco.Type != "block" || eco.PriceCents == nil || *eco.PriceCents != 5000 ||
		eco.Currency == nil || *eco.Currency != "USD" || eco.BlockTotalBytes == nil || *eco.BlockTotalBytes != 1000 ||
		eco.MaxConnections == nil || *eco.MaxConnections != 20 || eco.Backbone == nil || *eco.Backbone != "example" ||
		eco.RenewsAt != nil || eco.TermMonths != nil {
		t.Fatalf("provider-one economics: %+v", eco)
	}
	eco2, ok := doc.Economics["provider-two"]
	if !ok || eco2.Type != nil || eco2.MaxConnections == nil || *eco2.MaxConnections != defaultPoolCap {
		t.Fatalf("provider-two economics (nulls + default cap): %+v", eco2)
	}
	// Raw JSON field names/order surface: all ten whitelisted names present.
	for _, f := range []string{`"type"`, `"backbone"`, `"max_connections"`, `"price_cents"`, `"currency"`, `"term_months"`, `"renews_at"`, `"block_total_bytes"`, `"block_used_baseline_bytes"`, `"block_started_at"`} {
		if !strings.Contains(body, f) {
			t.Fatalf("economics JSON missing field %s", f)
		}
	}
}

func TestMetricsContainsKnownCounter(t *testing.T) {
	s := setupExportTest(t)
	rec := doReq(t, s, "/metrics", testExportToken)
	if rec.Code != http.StatusOK {
		t.Fatalf("got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`nntp_client_attempts{client="alice"} 42`,
		`nntp_client_bytes{client="alice"} 12345`,
		`nntp_provider_attempts{provider="provider-one"} 1041`, // includes old total
		`nntp_attempts_total 1041`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q", want)
		}
	}
}

func TestHealth(t *testing.T) {
	s := setupExportTest(t)
	rec := doReq(t, s, "/health", testExportToken)
	var h map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h["ok"] != true || h["listeners"] != float64(3) {
		t.Fatalf("health: %v", h)
	}
	if _, ok := h["uptime_seconds"]; !ok {
		t.Fatalf("health missing uptime_seconds: %v", h)
	}
}

func TestExportDisabledWithoutToken(t *testing.T) {
	srv, db := startExportListener(config{}, tls.Certificate{}, 1)
	if srv != nil || db != nil {
		t.Fatal("expected no listener without token")
	}
}

func TestExportConfiguredZeroBaseline(t *testing.T) {
	var cfg config
	if err := json.Unmarshal([]byte(`{"listeners":[
        {"name":"new","economics":{"type":"block","block_used_baseline_bytes":0,"price_cents":100}},
        {"name":"unset","economics":{"type":"block"}}
    ]}`), &cfg); err != nil {
		t.Fatal(err)
	}
	entries := economicsForExport(cfg.Listeners)
	e := entries["new"]
	if e.BlockUsedBaselineBytes == nil || *e.BlockUsedBaselineBytes != 0 || e.PriceCents == nil || *e.PriceCents != 100 || entries["unset"].BlockUsedBaselineBytes != nil {
		t.Fatal("configured zero baseline should survive config decoding and export")
	}
}
