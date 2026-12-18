package main

import (
	"container/list"
	"database/sql"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"sort"
	"strings"
	"sync"
	"time"
)

type statsConfig struct {
	SampleRate float64 `json:"sample_rate"`
	RawLog     bool    `json:"raw_log"`
}
type providerFlags struct {
	hit, miss      bool
	attempts, hits int64
}
type windowEntry struct {
	id        string
	touched   time.Time
	providers map[string]*providerFlags
}
type counterEngine struct {
	db      *sql.DB
	mu      sync.Mutex
	pending map[string]int64
	entries map[string]*list.Element
	order   *list.List
	rate    float64
	limit   int
	stop    chan struct{}
	done    chan struct{}
	flushMu sync.Mutex
}

func newCounterEngine(db *sql.DB, rate float64) *counterEngine {
	e := &counterEngine{db: db, pending: map[string]int64{}, entries: map[string]*list.Element{}, order: list.New(), rate: rate, limit: 500000, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(e.done)
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case now := <-t.C:
				e.sweep(now)
				if err := e.flush(now); err != nil {
					log.Printf("counter flush: %v", err)
				}
			case <-e.stop:
				return
			}
		}
	}()
	return e
}
func (e *counterEngine) Inc(name string, delta int64) {
	e.mu.Lock()
	e.pending[name] += delta
	e.mu.Unlock()
}
func sampled(id string, rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return float64(h.Sum64()>>11)/float64(uint64(1)<<53) < rate
}

var ageLabels = []string{"0-7d", "8-30d", "31-90d", "91-365d", "366-730d", "gt730d", "unknown"}

func ageBucket(a attempt) string {
	if a.Date == nil || a.Date.After(a.TS) {
		return "unknown"
	}
	d := a.TS.Sub(*a.Date).Hours() / 24
	switch {
	case d < 8:
		return ageLabels[0]
	case d < 31:
		return ageLabels[1]
	case d < 91:
		return ageLabels[2]
	case d < 366:
		return ageLabels[3]
	case d < 731:
		return ageLabels[4]
	default:
		return ageLabels[5]
	}
}

// Entity counters (additive): entity is the upstream provider, keys carry
// the client as the final segment so future consumers can split on the
// known ".requests.<result>." / ".bytes.down." / ".auth.fail." markers even
// when provider names contain dots or spaces. The "entity." prefix (not
// "usenet.") keeps these out of the legacy usenet.* totals. Storage
// keeps the dot-key form; the export document re-emits these rows as
// structured objects (see parseEntityCounter in export.go).
const gatewayEntity = "gateway"

func entityCounter(provider, middle, client string) string {
	return "entity." + provider + "." + middle + "." + client
}

// recordAuthFail counts one rejected client authentication (NNTP 481)
// under the "gateway" pseudo-entity. Only configured names become labels.
// Bucket other attempts together to bound cardinality and avoid storing arbitrary input.
func (e *counterEngine) recordAuthFail(client string) {
	if client == "" {
		client = "unknown"
	}
	e.Inc(entityCounter(gatewayEntity, "auth.fail", client), 1)
}

func (e *counterEngine) record(a attempt) {
	e.mu.Lock()
	defer e.mu.Unlock()
	prefix := "usenet." + a.Provider + "."
	if a.Client != "" {
		cp := "usenet.client." + a.Client + "."
		e.pending[cp+"attempts"]++
		if a.Result == "hit" {
			e.pending[cp+"hits"]++
		}
		e.pending[cp+"bytes"] += a.Bytes
		if a.Provider != "" {
			switch a.Result {
			case "hit", "miss", "error":
				e.pending[entityCounter(a.Provider, "requests."+a.Result, a.Client)]++
			}
			e.pending[entityCounter(a.Provider, "bytes.down", a.Client)] += a.Bytes
		}
	}
	e.pending[prefix+"attempts"]++
	seg := map[string]string{"hit": "hits", "miss": "misses", "error": "errors"}[a.Result]
	if seg == "" {
		seg = a.Result + "s"
	}
	e.pending[prefix+seg]++
	e.pending[prefix+"bytes"] += a.Bytes
	age := prefix + "age." + ageBucket(a) + "."
	if a.Result == "hit" || a.Result == "miss" {
		e.pending[age+"attempts"]++
	}
	if a.Result == "hit" {
		e.pending[age+"hits"]++
	}
	if a.MsgID == "" || !sampled(a.MsgID, e.rate) {
		return
	}
	now := time.Now()
	el := e.entries[a.MsgID]
	if el != nil && now.Sub(el.Value.(*windowEntry).touched) >= 2*time.Hour {
		e.evict(el)
		el = nil
	}
	if el == nil {
		el = e.order.PushBack(&windowEntry{id: a.MsgID, providers: map[string]*providerFlags{}})
		e.entries[a.MsgID] = el
	} else {
		e.order.MoveToBack(el)
	}
	entry := el.Value.(*windowEntry)
	entry.touched = now
	f := entry.providers[a.Provider]
	if f == nil {
		f = &providerFlags{}
		entry.providers[a.Provider] = f
	}
	f.attempts++
	if a.Result == "hit" {
		f.hit = true
		f.hits++
	}
	if a.Result == "miss" {
		f.miss = true
	}
	for e.order.Len() > e.limit {
		e.evict(e.order.Front())
	}
}
func (e *counterEngine) evict(el *list.Element) {
	x := el.Value.(*windowEntry)
	for p, f := range x.providers {
		otherMiss, otherHit := false, false
		for op, of := range x.providers {
			if op != p {
				otherMiss = otherMiss || of.miss
				otherHit = otherHit || of.hit
			}
		}
		prefix := "usenet." + p + "."
		if otherMiss {
			e.pending[prefix+"rescue.attempts"] += f.attempts
			e.pending[prefix+"rescue.hits"] += f.hits
			if f.hit && !otherHit {
				e.pending[prefix+"sole_source"]++
			}
		}
	}
	delete(e.entries, x.id)
	e.order.Remove(el)
}
func (e *counterEngine) sweep(now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for el := e.order.Front(); el != nil; el = e.order.Front() {
		if now.Sub(el.Value.(*windowEntry).touched) < 2*time.Hour {
			break
		}
		e.evict(el)
	}
}
func (e *counterEngine) flush(now time.Time) error {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()
	e.mu.Lock()
	batch := e.pending
	e.pending = map[string]int64{}
	e.mu.Unlock()
	tx, err := e.db.Begin()
	if err == nil {
		var st *sql.Stmt
		st, err = tx.Prepare(`INSERT INTO counters(counter,minute,res,value) VALUES(?,?,'m',?) ON CONFLICT(counter,minute,res) DO UPDATE SET value=value+excluded.value`)
		if err == nil {
			for k, v := range batch {
				if v != 0 {
					_, err = st.Exec(k, now.UTC().Truncate(time.Minute).Format(time.RFC3339), v)
					if err != nil {
						break
					}
				}
			}
			st.Close()
		}
		if err == nil {
			err = tx.Commit()
		} else {
			_ = tx.Rollback()
		}
	}
	if err != nil {
		e.mu.Lock()
		for k, v := range batch {
			e.pending[k] += v
		}
		e.pending["usenet.proxy.flush_errors"]++
		e.mu.Unlock()
	}
	return err
}
func (e *counterEngine) close() {
	close(e.stop)
	<-e.done
	e.mu.Lock()
	for e.order.Len() > 0 {
		e.evict(e.order.Front())
	}
	e.mu.Unlock()
	if err := e.flush(time.Now()); err != nil {
		log.Printf("final counter flush failed: %v", err)
	}
}

func compact(db *sql.DB, now time.Time) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Only complete target periods are folded, so a row never straddles a tier boundary.
	for _, tier := range []struct{ from, to, cutoff, format string }{{"m", "h", now.UTC().Add(-48 * time.Hour).Truncate(time.Hour).Format(time.RFC3339), "%Y-%m-%dT%H:00:00Z"}, {"h", "d", now.UTC().Add(-90 * 24 * time.Hour).Truncate(24 * time.Hour).Format(time.RFC3339), "%Y-%m-%dT00:00:00Z"}} {
		_, err = tx.Exec(`INSERT INTO counters(counter,minute,res,value) SELECT counter,strftime(?,minute),?,SUM(value) FROM counters WHERE res=? AND minute<? GROUP BY counter,strftime(?,minute) ON CONFLICT(counter,minute,res) DO UPDATE SET value=value+excluded.value`, tier.format, tier.to, tier.from, tier.cutoff, tier.format)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`DELETE FROM counters WHERE res=? AND minute<?`, tier.from, tier.cutoff)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
func printStats(db *sql.DB, days int, rate float64, w io.Writer, now time.Time) error {
	return printStatsWithEconomics(db, days, rate, w, now, nil)
}
func printStatsWithEconomics(db *sql.DB, days int, rate float64, w io.Writer, now time.Time, listeners []listenerConfig) error {
	q := `SELECT counter,SUM(value) FROM counters`
	var args []any
	if days > 0 { // Include buckets that overlap the requested window; old tiers cannot be split.
		q += ` WHERE (res='m' AND minute>=?) OR (res='h' AND minute>=?) OR (res='d' AND minute>=?)`
		cut := now.UTC().Add(-time.Duration(days) * 24 * time.Hour)
		args = []any{cut.Truncate(time.Minute).Format(time.RFC3339), cut.Truncate(time.Hour).Format(time.RFC3339), cut.Truncate(24 * time.Hour).Format(time.RFC3339)}
	}
	q += ` GROUP BY counter`
	rows, err := db.Query(q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	values := map[string]int64{}
	names := map[string]bool{}
	for rows.Next() {
		var k string
		var v int64
		if err = rows.Scan(&k, &v); err != nil {
			return err
		}
		values[k] = v
		if strings.HasPrefix(k, "usenet.") && strings.HasSuffix(k, ".attempts") && !strings.Contains(k, ".age.") && !strings.HasSuffix(k, ".rescue.attempts") {
			names[strings.TrimSuffix(strings.TrimPrefix(k, "usenet."), ".attempts")] = true
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if err = rows.Close(); err != nil {
		return err
	}
	sorted := make([]string, 0, len(names))
	for n := range names {
		sorted = append(sorted, n)
	}
	sort.Strings(sorted)
	pct := func(n, d float64) float64 {
		if d == 0 {
			return 0
		}
		return 100 * n / d
	}
	scale := 0.0
	if rate > 0 {
		scale = 1 / rate
	}
	for _, n := range sorted {
		p := "usenet." + n + "."
		get := func(s string) float64 { return float64(values[p+s]) }
		a, h := get("attempts"), get("hits")
		fmt.Fprintf(w, "%s: attempts=%.0f hits=%.0f completion=%.2f%% bytes=%.0f\n", n, a, h, pct(h, a), get("bytes"))
		ra, rh := get("rescue.attempts"), get("rescue.hits")
		fmt.Fprintf(w, "  sole-source=%.2f; rescue=%.2f/%.2f (%.2f%%)\n", get("sole_source")*scale, rh*scale, ra*scale, pct(rh, ra))
		for _, b := range ageLabels {
			aa, hh := get("age."+b+".attempts"), get("age."+b+".hits")
			fmt.Fprintf(w, "  age %s: %.0f/%.0f (%.2f%%)\n", b, hh, aa, pct(hh, aa))
		}
	}
	for _, l := range listeners {
		if l.Economics != nil {
			if err := printCost(db, w, now.UTC(), l); err != nil {
				return err
			}
		}
	}
	return nil
}

// byteTotal includes the bucket overlapping the start, as the stats report does.
func byteTotal(db *sql.DB, name string, start *time.Time, now time.Time) (int64, error) {
	q := `SELECT COALESCE(SUM(value),0) FROM counters WHERE counter=? AND minute<=?`
	args := []any{"usenet." + name + ".bytes", now.Format(time.RFC3339)}
	if start != nil {
		q += ` AND ((res='m' AND minute>=?) OR (res='h' AND minute>=?) OR (res='d' AND minute>=?))`
		args = append(args, start.Truncate(time.Minute).Format(time.RFC3339), start.Truncate(time.Hour).Format(time.RFC3339), start.Truncate(24*time.Hour).Format(time.RFC3339))
	}
	var n int64
	err := db.QueryRow(q, args...).Scan(&n)
	return n, err
}

func printCost(db *sql.DB, w io.Writer, now time.Time, l listenerConfig) error {
	e := l.Economics
	parse := func(s string) (time.Time, error) { return time.Parse("2006-01-02", s) }
	switch e.Type {
	case "unlimited":
		start := now.Add(-30 * 24 * time.Hour)
		bytes, err := byteTotal(db, l.Name, &start, now)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "%s cost:\n  last 30 days bytes=%d\n", l.Name, bytes)
		if e.RenewsAt != "" {
			renewal, err := parse(e.RenewsAt)
			if err != nil {
				return fmt.Errorf("%s renews_at: %w", l.Name, err)
			}
			today := now.Truncate(24 * time.Hour)
			fmt.Fprintf(w, "  days until renewal=%d\n", int(renewal.Sub(today).Hours()/24))
			if e.TermMonths > 0 && e.PriceCents > 0 {
				termStart := renewal.AddDate(0, -e.TermMonths, 0)
				termBytes, err := byteTotal(db, l.Name, &termStart, now)
				if err != nil {
					return err
				}
				if termBytes > 0 {
					fmt.Fprintf(w, "  effective cost per GB=%s %.4f\n", e.Currency, float64(e.PriceCents)/100*1e9/float64(termBytes))
				}
			}
		}
	case "block":
		var start *time.Time
		if e.BlockStartedAt != "" {
			t, err := parse(e.BlockStartedAt)
			if err != nil {
				return fmt.Errorf("%s block_started_at: %w", l.Name, err)
			}
			start = &t
		}
		bytes, err := byteTotal(db, l.Name, start, now)
		if err != nil {
			return err
		}
		consumed := e.BlockUsedBaselineBytes + bytes
		remaining := e.BlockTotalBytes - consumed
		if remaining < 0 {
			remaining = 0
		}
		pct := 0.0
		if e.BlockTotalBytes > 0 {
			pct = 100 * float64(consumed) / float64(e.BlockTotalBytes)
		}
		burnStart := now.Add(-14 * 24 * time.Hour)
		if start != nil && start.After(burnStart) {
			burnStart = *start
		}
		burnBytes, err := byteTotal(db, l.Name, &burnStart, now)
		if err != nil {
			return err
		}
		burn := float64(burnBytes) / 14
		fmt.Fprintf(w, "%s cost:\n  consumed bytes=%d remaining bytes=%d used=%.2f%%\n  average burn bytes/day=%.2f\n", l.Name, consumed, remaining, pct, burn)
		if burn > 0 {
			date := now.Truncate(24 * time.Hour).Add(time.Duration(float64(remaining) / burn * float64(24*time.Hour)))
			fmt.Fprintf(w, "  projected exhaustion=%s\n", date.Format("2006-01-02"))
		}
	}
	return nil
}
