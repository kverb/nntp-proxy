package main

import (
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

type exportConfig struct {
	Listen string `json:"listen"`
	Token  string `json:"token"`
}

type exportServer struct {
	db            *sql.DB
	token         string
	started       time.Time
	listenerCount int
	now           func() time.Time
	economics     map[string]exportEconomics
}

// exportEconomics is the whitelisted per-provider economics entry in the
// export document. Field names/order mirror ECO_FIELDS in
// scripts/export-rollup.py / publisher/src/rollup.ts so a future
// publisher can consume doc.economics in place of a config file.
// Pointer fields preserve the Python shape: absent values are null,
// never a fabricated zero. Credentials/upstream are never included.
type exportEconomics struct {
	Type                   *string `json:"type"`
	Backbone               *string `json:"backbone"`
	MaxConnections         *int64  `json:"max_connections"`
	PriceCents             *int64  `json:"price_cents"`
	Currency               *string `json:"currency"`
	TermMonths             *int64  `json:"term_months"`
	RenewsAt               *string `json:"renews_at"`
	BlockTotalBytes        *int64  `json:"block_total_bytes"`
	BlockUsedBaselineBytes *int64  `json:"block_used_baseline_bytes"`
	BlockStartedAt         *string `json:"block_started_at"`
}

const defaultPoolCap = 10

// economicsForExport builds the export economics map from the gateway's
// own parsed config: one entry per configured listener (provider),
// whitelisted fields only. As in the publisher's derivation,
// max_connections falls back to defaultPoolCap when unset/zero.
func economicsForExport(listeners []listenerConfig) map[string]exportEconomics {
	str := func(v string) *string {
		if v == "" {
			return nil
		}
		return &v
	}
	num := func(v int64) *int64 {
		if v == 0 {
			return nil
		}
		return &v
	}
	out := make(map[string]exportEconomics, len(listeners))
	for _, l := range listeners {
		if l.Name == "" {
			continue
		}
		var entry exportEconomics
		if e := l.Economics; e != nil {
			entry = exportEconomics{
				Type:            str(e.Type),
				Backbone:        str(e.Backbone),
				PriceCents:      num(e.PriceCents),
				Currency:        str(e.Currency),
				TermMonths:      num(int64(e.TermMonths)),
				RenewsAt:        str(e.RenewsAt),
				BlockTotalBytes: num(e.BlockTotalBytes),

				BlockStartedAt: str(e.BlockStartedAt),
			}
			if e.baselineSet || e.BlockUsedBaselineBytes != 0 {
				baseline := e.BlockUsedBaselineBytes
				entry.BlockUsedBaselineBytes = &baseline
			}
			if e.MaxConnections > 0 {
				mc := int64(e.MaxConnections)
				entry.MaxConnections = &mc
			}
		}
		if entry.MaxConnections == nil {
			mc := int64(defaultPoolCap)
			entry.MaxConnections = &mc
		}
		out[l.Name] = entry
	}
	return out
}

// counterRow is one entry of the export's counters array, in one of two
// shapes: legacy rows carry the dot-key Counter string; entity rows
// (stored in the DB as "entity.<provider>.<metric>.<client>") are
// emitted as structured objects with Counter empty so it is omitted.
type counterRow struct {
	Entity  string `json:"entity,omitempty"`
	Metric  string `json:"metric,omitempty"`
	Client  string `json:"client,omitempty"`
	Counter string `json:"counter,omitempty"`
	Minute  string `json:"minute"`
	Res     string `json:"res"`
	Value   int64  `json:"value"`
}

// entityMetrics are the known entity counter middles. The marker parse
// (not dot-splitting) survives providers and clients containing dots.
var entityMetrics = []string{"requests.hit", "requests.miss", "requests.error", "bytes.down", "auth.fail"}

// parseEntityCounter splits "entity.<provider>.<metric>.<client>" on
// the earliest known ".<metric>." marker. Unrecognized names return
// ok==false and are exported in the legacy string-key shape.
func parseEntityCounter(counter string) (entity, metric, client string, ok bool) {
	rest, found := strings.CutPrefix(counter, "entity.")
	if !found {
		return "", "", "", false
	}
	bestIdx := -1
	for _, m := range entityMetrics {
		if idx := strings.Index(rest, "."+m+"."); idx >= 0 && (bestIdx < 0 || idx < bestIdx) {
			bestIdx, entity, metric, client = idx, rest[:idx], m, rest[idx+len(m)+2:]
		}
	}
	if bestIdx < 0 || entity == "" || client == "" {
		return "", "", "", false
	}
	return entity, metric, client, true
}

// exportCounterRow converts a stored counter row for the wire: entity
// counters become structured objects, everything else keeps the
// legacy string-key shape.
func exportCounterRow(c counterRow) counterRow {
	if entity, metric, client, ok := parseEntityCounter(c.Counter); ok {
		return counterRow{Entity: entity, Metric: metric, Client: client, Minute: c.Minute, Res: c.Res, Value: c.Value}
	}
	return c
}

type eventRow struct {
	RowID    int64  `json:"rowid"`
	TS       string `json:"ts"`
	Kind     string `json:"kind"`
	Provider string `json:"provider"`
	Detail   string `json:"detail"`
}
type gatewayStatusRow struct {
	Provider  string `json:"provider"`
	State     string `json:"state"`
	Breaker   string `json:"breaker"`
	PoolInUse int64  `json:"pool_in_use"`
}
type exportDoc struct {
	GatewayID     string             `json:"gateway_id"`
	ExportedAt    string             `json:"exported_at"`
	Counters      []counterRow       `json:"counters"`
	Events        []eventRow         `json:"events"`
	GatewayStatus []gatewayStatusRow `json:"gateway_status"`
	// Economics is additive: providers keyed by name, whitelisted cost
	// fields from the gateway config (see exportEconomics). Existing
	// consumers that ignore unknown fields are unaffected.
	Economics map[string]exportEconomics `json:"economics"`
}

func openReadOnlyDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func newExportServer(db *sql.DB, token string, listenerCount int) *exportServer {
	return newExportServerWithEconomics(db, token, listenerCount, nil)
}

func newExportServerWithEconomics(db *sql.DB, token string, listenerCount int, economics map[string]exportEconomics) *exportServer {
	if economics == nil {
		economics = map[string]exportEconomics{}
	}
	return &exportServer{db: db, token: token, started: time.Now(), listenerCount: listenerCount, now: time.Now, economics: economics}
}

func (s *exportServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/export", s.requireAuth(s.handleExport))
	mux.HandleFunc("/metrics", s.requireAuth(s.handleMetrics))
	mux.HandleFunc("/health", s.requireAuth(s.handleHealth))
	return mux
}

func (s *exportServer) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		token, ok := strings.CutPrefix(auth, "Bearer ")
		if !ok || token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(s.token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		next(w, r)
	}
}

func (s *exportServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":             true,
		"uptime_seconds": int64(s.now().Sub(s.started).Seconds()),
		"listeners":      s.listenerCount,
	})
}

func (s *exportServer) handleExport(w http.ResponseWriter, r *http.Request) {
	now := s.now().UTC()
	cut := now.Add(-48 * time.Hour)
	counters := []counterRow{}
	rows, err := s.db.Query(`SELECT counter,minute,res,value FROM counters WHERE (res='m' AND minute>=?) OR (res='h' AND minute>=?) OR (res='d' AND minute>=?) ORDER BY minute,counter,res`,
		cut.Truncate(time.Minute).Format(time.RFC3339), cut.Truncate(time.Hour).Format(time.RFC3339), cut.Truncate(24*time.Hour).Format(time.RFC3339))
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		log.Printf("export counters: %v", err)
		return
	}
	for rows.Next() {
		var c counterRow
		if err := rows.Scan(&c.Counter, &c.Minute, &c.Res, &c.Value); err != nil {
			rows.Close()
			http.Error(w, "internal error", http.StatusInternalServerError)
			log.Printf("export counters scan: %v", err)
			return
		}
		counters = append(counters, exportCounterRow(c))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	rows.Close()

	events := []eventRow{}
	erows, err := s.db.Query(`SELECT rowid,ts,kind,provider,detail FROM (SELECT rowid,ts,kind,provider,detail FROM events ORDER BY rowid DESC LIMIT 500) ORDER BY rowid ASC`)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		log.Printf("export events: %v", err)
		return
	}
	for erows.Next() {
		var e eventRow
		if err := erows.Scan(&e.RowID, &e.TS, &e.Kind, &e.Provider, &e.Detail); err != nil {
			erows.Close()
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		events = append(events, e)
	}
	if err := erows.Err(); err != nil {
		erows.Close()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	erows.Close()

	status := []gatewayStatusRow{}
	srows, err := s.db.Query(`SELECT provider,state,breaker,pool_in_use FROM gateway_status ORDER BY provider`)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		log.Printf("export gateway_status: %v", err)
		return
	}
	for srows.Next() {
		var g gatewayStatusRow
		if err := srows.Scan(&g.Provider, &g.State, &g.Breaker, &g.PoolInUse); err != nil {
			srows.Close()
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		status = append(status, g)
	}
	if err := srows.Err(); err != nil {
		srows.Close()
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	srows.Close()

	host, _ := os.Hostname()
	economics := s.economics
	if economics == nil {
		economics = map[string]exportEconomics{}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(exportDoc{
		GatewayID: host, ExportedAt: now.Format(time.RFC3339),
		Counters: counters, Events: events, GatewayStatus: status,
		Economics: economics,
	})
}

func escapeLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return v
}

func (s *exportServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.Query(`SELECT counter,SUM(value) FROM counters GROUP BY counter`)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		log.Printf("metrics counters: %v", err)
		return
	}
	defer rows.Close()
	// kind -> entity -> metric -> value ; kind is "client" or "provider"
	data := map[string]map[string]map[string]int64{"client": {}, "provider": {}}
	want := map[string]bool{"attempts": true, "hits": true, "bytes": true, "misses": true, "errors": true}
	for rows.Next() {
		var name string
		var v int64
		if err := rows.Scan(&name, &v); err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		rest, ok := strings.CutPrefix(name, "usenet.")
		if !ok {
			continue
		}
		idx := strings.LastIndex(rest, ".")
		if idx < 0 {
			continue
		}
		entityPart, metric := rest[:idx], rest[idx+1:]
		if !want[metric] || strings.Contains(entityPart, ".age.") || strings.HasSuffix(entityPart, ".rescue") {
			continue
		}
		kind, entity := "provider", entityPart
		if e, ok := strings.CutPrefix(entityPart, "client."); ok {
			kind, entity = "client", e
		} else if e, ok := strings.CutPrefix(entityPart, "provider."); ok {
			entity = e
		} else if entityPart == "proxy" || entity == "" {
			continue
		}
		if entity == "" {
			continue
		}
		if data[kind][entity] == nil {
			data[kind][entity] = map[string]int64{}
		}
		data[kind][entity][metric] += v
	}
	if err := rows.Err(); err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	metrics := []string{"attempts", "hits", "bytes", "misses", "errors"}
	// Emit HELP/TYPE once per metric family that will appear.
	totals := map[string]int64{}
	for _, m := range metrics {
		for _, kind := range []string{"client", "provider"} {
			// Totals from providers when present, to avoid double-counting client+provider.
			entities := make([]string, 0, len(data[kind]))
			for e := range data[kind] {
				entities = append(entities, e)
			}
			sort.Strings(entities)
			has := false
			for _, e := range entities {
				if _, ok := data[kind][e][m]; ok {
					has = true
					break
				}
			}
			if !has {
				continue
			}
			fam := "nntp_" + kind + "_" + m
			fmt.Fprintf(w, "# HELP %s Total %s per %s.\n# TYPE %s counter\n", fam, m, kind, fam)
			for _, e := range entities {
				v, ok := data[kind][e][m]
				if !ok {
					continue
				}
				fmt.Fprintf(w, "%s{%s=\"%s\"} %d\n", fam, kind, escapeLabel(e), v)
			}
		}
	}
	// Totals (provider-based if any provider data, else client-based).
	src := "provider"
	if len(data["provider"]) == 0 {
		src = "client"
	}
	for _, m := range metrics {
		var tot int64
		has := false
		for _, mm := range data[src] {
			if v, ok := mm[m]; ok {
				tot += v
				has = true
			}
		}
		if has {
			totals[m] = tot
		}
	}
	for _, m := range []string{"attempts", "hits", "bytes"} {
		if tot, ok := totals[m]; ok {
			fam := "nntp_" + m + "_total"
			fmt.Fprintf(w, "# HELP %s Total %s across all %ss.\n# TYPE %s counter\n%s %d\n", fam, m, src, fam, fam, tot)
		}
	}
}

// startExportListener starts the HTTPS export server when configured.
// Returns the server (for shutdown) or nil when disabled. Token is never logged.
func startExportListener(c config, cert tls.Certificate, listenerCount int) (*http.Server, *sql.DB) {
	if c.Export == nil || c.Export.Token == "" {
		return nil, nil
	}
	listen := c.Export.Listen
	if listen == "" {
		listen = ":9118"
	}
	roDB, err := openReadOnlyDB(c.DB)
	if err != nil {
		log.Printf("export listener disabled: read-only db open failed: %v", err)
		return nil, nil
	}
	es := newExportServerWithEconomics(roDB, c.Export.Token, listenerCount, economicsForExport(c.Listeners))
	srv := &http.Server{
		Addr:              listen,
		Handler:           es.handler(),
		TLSConfig:         &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("export listener serving HTTPS on %s", listen)
		if err := srv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			log.Printf("export listener: %v", err)
		}
	}()
	return srv, roDB
}
