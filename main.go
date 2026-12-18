package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/mail"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "modernc.org/sqlite"
)

type listenerConfig struct {
	Port      int              `json:"port"`
	Name      string           `json:"name"`
	Upstream  string           `json:"upstream"`
	Username  string           `json:"username"`
	Password  string           `json:"password"`
	Economics *economicsConfig `json:"economics"`
}
type economicsConfig struct {
	baselineSet            bool
	Type                   string `json:"type"`
	PriceCents             int64  `json:"price_cents"`
	Currency               string `json:"currency"`
	TermMonths             int    `json:"term_months"`
	RenewsAt               string `json:"renews_at"`
	BlockTotalBytes        int64  `json:"block_total_bytes"`
	BlockUsedBaselineBytes int64  `json:"block_used_baseline_bytes"`
	BlockStartedAt         string `json:"block_started_at"`
	MaxConnections         int    `json:"max_connections"`
	Backbone               string `json:"backbone"`
}

// A block can start with exactly zero bytes used. Keep that distinct
// from an unspecified baseline in the export while accounting uses int64.
func (e *economicsConfig) UnmarshalJSON(data []byte) error {
	type plain economicsConfig
	var decoded struct {
		plain
		Baseline *int64 `json:"block_used_baseline_bytes"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*e = economicsConfig(decoded.plain)
	if decoded.Baseline != nil {
		e.baselineSet = true
		e.BlockUsedBaselineBytes = *decoded.Baseline
	}
	return nil
}

type clientConfig struct {
	Username string `json:"username"`
	Password string `json:"password"`
}
type config struct {
	DisableOverflow bool             `json:"disable_overflow"`
	Clients         []clientConfig   `json:"clients"`
	ListenAddress   string           `json:"listen_address"`
	Cert            string           `json:"tls_cert"`
	Key             string           `json:"tls_key"`
	DB              string           `json:"sqlite_path"`
	Listeners       []listenerConfig `json:"listeners"`
	Stats           statsConfig      `json:"stats"`
	Export          *exportConfig    `json:"export"`
}
type attempt struct {
	TS                       time.Time
	Provider, MsgID, Command string
	Client                   string
	ByNumber                 bool
	Code                     int
	Result                   string
	Bytes                    int64
	Date                     *time.Time
	Latency                  int64
}
type store struct {
	db      *sql.DB
	rows    chan attempt
	dropped atomic.Uint64
	done    chan struct{}
}

func openDB(path string) (*sql.DB, error) {
	db, e := sql.Open("sqlite", path)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	_, e = db.Exec(`PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS events (ts TEXT NOT NULL, kind TEXT NOT NULL, provider TEXT NOT NULL, detail TEXT NOT NULL); CREATE TABLE IF NOT EXISTS pool_status(provider TEXT PRIMARY KEY, details TEXT NOT NULL); CREATE TABLE IF NOT EXISTS gateway_status (provider TEXT PRIMARY KEY, state TEXT NOT NULL, breaker TEXT NOT NULL, pool_in_use INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS counters (counter TEXT NOT NULL, minute TEXT NOT NULL, res TEXT NOT NULL, value INTEGER NOT NULL, PRIMARY KEY(counter, minute, res));`)
	if e != nil {
		db.Close()
		return nil, e
	}
	return db, nil
}
func newStore(db *sql.DB) *store {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS attempts (ts_utc TEXT NOT NULL, provider TEXT NOT NULL, msgid TEXT NOT NULL, command TEXT NOT NULL, by_number INTEGER NOT NULL, status_code INTEGER NOT NULL, result TEXT NOT NULL, response_bytes INTEGER NOT NULL, article_date TEXT, latency_ms INTEGER NOT NULL); CREATE INDEX IF NOT EXISTS attempts_ts ON attempts(ts_utc); CREATE INDEX IF NOT EXISTS attempts_msgid ON attempts(msgid);`)
	if err != nil {
		log.Printf("raw log setup: %v", err)
	}
	s := &store{db: db, rows: make(chan attempt, 8192), done: make(chan struct{})}
	go s.run()
	return s
}
func (s *store) put(a attempt) {
	select {
	case s.rows <- a:
	default:
		s.dropped.Add(1)
	}
}
func (s *store) run() {
	defer close(s.done)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	batch := make([]attempt, 0, 500)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		tx, e := s.db.Begin()
		if e == nil {
			var st *sql.Stmt
			st, e = tx.Prepare(`INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?)`)
			if e == nil {
				for _, a := range batch {
					var d any
					if a.Date != nil {
						d = a.Date.UTC().Format(time.RFC3339Nano)
					}
					_, e = st.Exec(a.TS.UTC().Format(time.RFC3339Nano), a.Provider, a.MsgID, a.Command, a.ByNumber, a.Code, a.Result, a.Bytes, d, a.Latency)
					if e != nil {
						break
					}
				}
				st.Close()
			}
			if e == nil {
				e = tx.Commit()
			} else {
				tx.Rollback()
			}
		}
		if e != nil {
			s.dropped.Add(uint64(len(batch)))
			log.Printf("database batch failed: %v", e)
		}
		batch = batch[:0]
	}
	for {
		select {
		case a, ok := <-s.rows:
			if !ok {
				flush()
				return
			}
			batch = append(batch, a)
			if len(batch) >= 500 {
				flush()
			}
		case <-tick.C:
			flush()
			if n := s.dropped.Load(); n > 0 {
				log.Printf("dropped log rows: %d", n)
			}
		}
	}
}

type event struct {
	client bool
	data   []byte
	at     time.Time
}
type tap struct {
	ch       chan event
	stopped  atomic.Bool
	provider string
	emit     func(attempt)
	done     chan struct{}
}

func newTap(provider string, emit func(attempt)) *tap {
	t := &tap{ch: make(chan event, 256), provider: provider, emit: emit, done: make(chan struct{})}
	go t.run()
	return t
}
func (t *tap) feed(client bool, b []byte) {
	if t.stopped.Load() {
		return
	}
	cp := append([]byte(nil), b...)
	select {
	case t.ch <- event{client, cp, time.Now()}:
	default:
		t.stopped.Store(true)
	}
}

type pending struct {
	a       attempt
	tracked bool
}

func (t *tap) run() {
	defer close(t.done)
	var cb, sb []byte
	var queue []pending
	var active *attempt
	var header bool
	greeting := true
	multilineOther := false
	fail := func() { t.stopped.Store(true) }
	line := func(client bool, raw []byte, at time.Time) {
		if t.stopped.Load() {
			return
		}
		if len(raw) < 2 || raw[len(raw)-2] != '\r' {
			fail()
			return
		}
		s := string(raw[:len(raw)-2])
		if client {
			f := strings.Fields(s)
			if len(f) == 0 {
				fail()
				return
			}
			p := pending{}
			cmd := strings.ToUpper(f[0])
			if cmd == "ARTICLE" || cmd == "BODY" || cmd == "HEAD" || cmd == "STAT" {
				if len(f) > 2 {
					fail()
					return
				}
				p.tracked = true
				p.a = attempt{TS: at, Provider: t.provider, Command: cmd}
				if len(f) == 2 && strings.HasPrefix(f[1], "<") && strings.HasSuffix(f[1], ">") {
					p.a.MsgID = f[1]
				} else if len(f) == 1 {
					p.a.ByNumber = true
				} else if _, e := strconv.ParseUint(f[1], 10, 64); e == nil {
					p.a.ByNumber = true
				} else {
					fail()
					return
				}
			}
			queue = append(queue, p)
			if len(queue) > 1024 {
				fail()
			}
			return
		}
		if active != nil {
			if active.Command == "ARTICLE" || active.Command == "BODY" {
				active.Bytes += int64(len(raw))
			}
			if s == "." {
				t.emit(*active)
				active = nil
				header = false
				return
			}
			if header {
				if s == "" {
					header = false
				} else if len(s) >= 5 && strings.EqualFold(s[:5], "Date:") {
					if d, e := mail.ParseDate(strings.TrimSpace(s[5:])); e == nil {
						u := d.UTC()
						active.Date = &u
					}
				}
			}
			return
		}
		if multilineOther {
			if s == "." {
				multilineOther = false
			}
			return
		}
		if len(s) < 3 {
			fail()
			return
		}
		code, e := strconv.Atoi(s[:3])
		if e != nil || (len(s) > 3 && s[3] != ' ') {
			fail()
			return
		}
		if greeting {
			greeting = false
			if code != 200 && code != 201 {
				fail()
			}
			return
		}
		if len(queue) == 0 {
			fail()
			return
		}
		p := queue[0]
		queue = queue[1:]
		if !p.tracked {
			switch code {
			case 100, 101, 215, 224, 225, 230, 231, 282:
				multilineOther = true
			}
			return
		}
		a := p.a
		a.Code = code
		a.Latency = at.Sub(a.TS).Milliseconds()
		switch {
		case code >= 220 && code <= 223:
			expected := map[string]int{"ARTICLE": 220, "HEAD": 221, "BODY": 222, "STAT": 223}[a.Command]
			if code != expected {
				fail()
				return
			}
			a.Result = "hit"
			if a.Command == "STAT" {
				t.emit(a)
			} else {
				active = &a
				header = a.Command == "ARTICLE" || a.Command == "HEAD"
			}
		case code == 430 || code == 423:
			a.Result = "miss"
			t.emit(a)
		case code >= 400 && code <= 599:
			a.Result = "error"
			t.emit(a)
		default:
			fail()
		}
	}
	for ev := range t.ch {
		if t.stopped.Load() {
			return
		}
		buf := &sb
		if ev.client {
			buf = &cb
		}
		for _, b := range ev.data {
			*buf = append(*buf, b)
			if len(*buf) > 65536 {
				fail()
				return
			}
			if b == '\n' {
				line(ev.client, *buf, ev.at)
				*buf = (*buf)[:0]
				if t.stopped.Load() {
					return
				}
			}
		}
	}
}
func relay(client, up net.Conn, provider string, emit func(attempt)) {
	t := newTap(provider, emit)
	var wg sync.WaitGroup
	wg.Add(2)
	copyOne := func(dst, src net.Conn, clientSide bool) {
		defer wg.Done()
		buf := make([]byte, 32*1024)
		for {
			n, e := src.Read(buf)
			if n > 0 {
				t.feed(clientSide, buf[:n])
				if _, w := dst.Write(buf[:n]); w != nil {
					break
				}
			}
			if e != nil {
				break
			}
		}
		client.Close()
		up.Close()
	}
	go copyOne(up, client, true)
	go copyOne(client, up, false)
	wg.Wait()
	close(t.ch)
	<-t.done
}
func serveConn(c net.Conn, l listenerConfig, emit func(attempt), tlsConfig *tls.Config) {
	defer c.Close()
	host, _, e := net.SplitHostPort(l.Upstream)
	if e != nil {
		return
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second}
	u, e := tls.DialWithDialer(dialer, "tcp", l.Upstream, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
	if e != nil {
		log.Printf("upstream %s: %v", l.Name, e)
		return
	}
	defer u.Close()
	relay(tls.Server(c, tlsConfig), u, l.Name, emit)
}
func main() {
	if e := run(); e != nil {
		log.Fatal(e)
	}
}
func run() error {
	if len(os.Args) > 1 && (os.Args[1] == "stats" || os.Args[1] == "compact") {
		if os.Args[1] == "stats" && len(os.Args) > 2 && os.Args[2] == "status" {
			os.Args = append(os.Args[:2], os.Args[3:]...)
			os.Args[1] = "status"
		}
		command := os.Args[1]
		f := flag.NewFlagSet(command, flag.ContinueOnError)
		days := f.Int("days", 0, "limit to recent days (0 = all)")
		path := f.String("db", "", "SQLite path (defaults to config)")
		cfg := f.String("config", "config.json", "config file")
		sampleRate := f.Float64("sample-rate", -1, "sampling rate for reports (overrides config)")
		if e := f.Parse(os.Args[2:]); e != nil {
			return e
		}
		if *days < 0 {
			return fmt.Errorf("days must be nonnegative")
		}
		rate := 1.0
		var listeners []listenerConfig
		if *path == "" {
			c, e := loadConfig(*cfg)
			if e != nil {
				return e
			}
			*path = c.DB
			rate = c.Stats.SampleRate
			listeners = c.Listeners
		}
		if *sampleRate != -1 {
			if *sampleRate < 0 || *sampleRate > 1 {
				return fmt.Errorf("sample-rate must be between 0 and 1")
			}
			rate = *sampleRate
		}
		db, e := openDB(*path)
		if e != nil {
			return e
		}
		defer db.Close()
		if command == "status" {
			return printStatus(db, os.Stdout, listeners)
		}
		if command == "compact" {
			return compact(db, time.Now())
		}
		return printStatsWithEconomics(db, *days, rate, os.Stdout, time.Now(), listeners)
	}
	f := flag.NewFlagSet("serve", flag.ContinueOnError)
	cfg := f.String("config", "config.json", "config file")
	if e := f.Parse(os.Args[1:]); e != nil {
		return e
	}
	c, e := loadConfig(*cfg)
	if e != nil {
		return e
	}
	if info, err := os.Stat(*cfg); err == nil && info.Mode().Perm()&0077 != 0 {
		log.Printf("warning: config %s permissions are wider than 0600", *cfg)
	}
	cert, e := tls.LoadX509KeyPair(c.Cert, c.Key)
	if e != nil {
		return e
	}
	db, e := openDB(c.DB)
	if e != nil {
		return e
	}
	defer db.Close()
	if e := compact(db, time.Now()); e != nil {
		log.Printf("compaction failed: %v", e)
	}
	engine := newCounterEngine(db, c.Stats.SampleRate)
	var raw *store
	if c.Stats.RawLog {
		raw = newStore(db)
	}
	emit := func(a attempt) {
		engine.record(a)
		if raw != nil {
			raw.put(a)
		}
	}
	stopStats := func() {
		engine.close()
		if raw != nil {
			close(raw.rows)
			<-raw.done
			log.Printf("dropped log rows: %d", raw.dropped.Load())
		}
	}
	var listeners []net.Listener
	for _, l := range c.Listeners {
		ln, e := net.Listen("tcp", net.JoinHostPort(c.ListenAddress, strconv.Itoa(l.Port)))
		if e != nil {
			for _, x := range listeners {
				x.Close()
			}
			stopStats()
			return e
		}
		listeners = append(listeners, ln)
	}
	gw := newGateway(c, db, engine, emit)
	defer gw.close()
	gatewayListener, e := net.Listen("tcp", net.JoinHostPort(c.ListenAddress, "9119"))
	if e != nil {
		for _, x := range listeners {
			x.Close()
		}
		stopStats()
		return e
	}
	exportSrv, exportDB := startExportListener(c, cert, len(listeners)+1)
	if exportDB != nil {
		defer exportDB.Close()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var wg sync.WaitGroup
	var conns sync.Map
	var acceptWG sync.WaitGroup
	for i, ln := range listeners {
		acceptWG.Add(1)
		l := c.Listeners[i]
		go func() {
			defer acceptWG.Done()
			for {
				conn, e := ln.Accept()
				if e != nil {
					return
				}
				wg.Add(1)
				conns.Store(conn, struct{}{})
				go func() {
					defer wg.Done()
					defer conns.Delete(conn)
					gw.providers[i].legacy(conn, func() {
						serveConn(conn, l, emit, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
					})
				}()
			}
		}()
	}
	acceptWG.Add(1)
	go func() {
		defer acceptWG.Done()
		for {
			conn, err := gatewayListener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			conns.Store(conn, struct{}{})
			go func() {
				defer wg.Done()
				defer conns.Delete(conn)
				gw.serve(tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
			}()
		}
	}()
	<-ctx.Done()
	if exportSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = exportSrv.Shutdown(shutdownCtx)
		cancel()
	}
	gatewayListener.Close()
	for _, ln := range listeners {
		ln.Close()
	}
	acceptWG.Wait()
	conns.Range(func(k, v any) bool { k.(net.Conn).Close(); return true })
	wg.Wait()
	stopStats()
	return nil
}
func loadConfig(path string) (config, error) {
	var c config
	c.Stats.SampleRate = 1
	b, e := os.ReadFile(path)
	if e != nil {
		return c, e
	}
	if e = json.Unmarshal(b, &c); e != nil {
		return c, e
	}
	if c.Stats.SampleRate < 0 || c.Stats.SampleRate > 1 {
		return c, fmt.Errorf("stats.sample_rate must be between 0 and 1")
	}
	if c.Cert == "" || c.Key == "" || c.DB == "" || len(c.Listeners) == 0 {
		return c, fmt.Errorf("config requires tls_cert, tls_key, sqlite_path and listeners")
	}
	clientNames := map[string]bool{}
	for _, client := range c.Clients {
		if client.Username == "" || client.Password == "" || clientNames[client.Username] || strings.ContainsAny(client.Username+client.Password, " \t\r\n") {
			return c, fmt.Errorf("invalid or duplicate client credentials")
		}
		clientNames[client.Username] = true
	}
	if c.ListenAddress == "" {
	}
	names := map[string]bool{}
	ports := map[int]bool{}
	for _, l := range c.Listeners {
		if l.Name == "" || names[l.Name] || l.Port == 9119 || l.Port < 1 || l.Port > 65535 || ports[l.Port] {
			return c, fmt.Errorf("invalid or duplicate listener")
		}
		if _, _, e := net.SplitHostPort(l.Upstream); e != nil {
			return c, e
		}
		names[l.Name] = true
		ports[l.Port] = true
	}
	return c, nil
}
