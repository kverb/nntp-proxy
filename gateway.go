package main

import (
	"bufio"
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/mail"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const breakerCooldown = 5 * time.Minute

var dialUpstream = func(address, host string) (net.Conn, error) {
	return tls.DialWithDialer(&net.Dialer{Timeout: 15 * time.Second}, "tcp", address, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12})
}

type upstreamConn struct {
	net.Conn
	r          *bufio.Reader
	idleSince  time.Time
	reused     bool
	statusRead bool
}
type provider struct {
	cfg      listenerConfig
	gw       *gateway
	slots    chan struct{}
	mu       sync.Mutex
	idle     []*upstreamConn
	failures int
	until    time.Time
	probe    bool
	down     bool
	low      map[int]bool
	bytes    int64
}
type gateway struct {
	cfg       config
	db        *sql.DB
	engine    *counterEngine
	emit      func(attempt)
	providers []*provider
	mu        sync.Mutex
	dates     map[string]time.Time
}

func newGateway(c config, db *sql.DB, engine *counterEngine, emit func(attempt)) *gateway {
	g := &gateway{cfg: c, db: db, engine: engine, emit: emit, dates: map[string]time.Time{}}
	for _, l := range c.Listeners {
		n := defaultPoolCap
		if l.Economics != nil && l.Economics.MaxConnections > 0 {
			n = l.Economics.MaxConnections
		}
		p := &provider{cfg: l, gw: g, slots: make(chan struct{}, n), low: map[int]bool{}}
		if l.Economics != nil && l.Economics.Type == "block" {
			var start *time.Time
			if t, e := time.Parse("2006-01-02", l.Economics.BlockStartedAt); e == nil {
				start = &t
			}
			p.bytes, _ = byteTotal(db, l.Name, start, time.Now().UTC())
			for _, x := range []int{25, 10, 5} {
				if l.Economics.BlockTotalBytes > 0 && (l.Economics.BlockUsedBaselineBytes+p.bytes)*100 >= l.Economics.BlockTotalBytes*int64(100-x) {
					p.low[x] = true
				}
			}
		}
		g.providers = append(g.providers, p)
		p.status()
	}
	return g
}
func (g *gateway) event(kind, provider, detail string) {
	if _, e := g.db.Exec(`INSERT INTO events(ts,kind,provider,detail) VALUES(?,?,?,?)`, time.Now().UTC().Format(time.RFC3339Nano), kind, provider, detail); e != nil {
		fmt.Printf("event: %v\n", e)
	}
}
func (p *provider) status() { p.mu.Lock(); defer p.mu.Unlock(); p.statusLocked() }
func (p *provider) statusLocked() {
	state, breaker := "up", "closed"
	if !p.until.IsZero() {
		state = "benched"
		breaker = "open"
		if time.Now().After(p.until) {
			breaker = "half-open"
		}
	}
	if p.down && state == "up" {
		state = "down"
	}
	_, _ = p.gw.db.Exec(`INSERT INTO gateway_status VALUES(?,?,?,?) ON CONFLICT(provider) DO UPDATE SET state=excluded.state,breaker=excluded.breaker,pool_in_use=excluded.pool_in_use`, p.cfg.Name, state, breaker, len(p.slots))
}
func (p *provider) permit() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.until.IsZero() {
		if time.Now().Before(p.until) || p.probe {
			return false
		}
		p.probe = true
	}
	return true
}
func (p *provider) result(ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ok {
		was := !p.until.IsZero()
		p.failures = 0
		p.until = time.Time{}
		p.probe = false
		p.down = false
		if was {
			p.gw.event("breaker_recover", p.cfg.Name, "provider recovered")
		}
	} else {
		p.failures++
		p.down = true
		if p.probe || p.failures >= 5 {
			p.until = time.Now().Add(breakerCooldown)
			p.probe = false
			p.gw.event("breaker_trip", p.cfg.Name, "five consecutive errors or probe failed")
		}
	}
	p.statusLocked()
}
func (p *provider) acquire() (*upstreamConn, error) {
	return p.acquireConn(false)
}
func (p *provider) acquireConn(fresh bool) (*upstreamConn, error) {
	select {
	case p.slots <- struct{}{}:
	default:
		p.gw.event("pool_saturation", p.cfg.Name, fmt.Sprintf("limit %d", cap(p.slots)))
		select {
		case p.slots <- struct{}{}:
		case <-time.After(15 * time.Second):
			return nil, fmt.Errorf("pool timeout")
		}
	}
	p.status()
	p.mu.Lock()
	for !fresh && len(p.idle) > 0 {
		n := len(p.idle)
		c := p.idle[n-1]
		p.idle = p.idle[:n-1]
		if time.Since(c.idleSince) > 60*time.Second {
			c.Close()
			continue
		}
		c.reused = true
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	host, _, err := net.SplitHostPort(p.cfg.Upstream)
	if err != nil {
		p.release(nil, false)
		return nil, err
	}
	c, err := dialUpstream(p.cfg.Upstream, host)
	if err != nil {
		p.release(nil, false)
		return nil, err
	}
	u := &upstreamConn{Conn: c, r: bufio.NewReader(c)}
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	line, err := u.r.ReadString('\n')
	if err == nil && !strings.HasPrefix(line, "200 ") && !strings.HasPrefix(line, "201 ") {
		err = fmt.Errorf("greeting: %s", strings.TrimSpace(line))
	}
	if err == nil && p.cfg.Username != "" {
		_, err = fmt.Fprintf(c, "AUTHINFO USER %s\r\n", p.cfg.Username)
		if err == nil {
			line, err = u.r.ReadString('\n')
		}
		if err == nil && strings.HasPrefix(line, "381") {
			_, err = fmt.Fprintf(c, "AUTHINFO PASS %s\r\n", p.cfg.Password)
			if err == nil {
				line, err = u.r.ReadString('\n')
			}
		}
		if err == nil && !strings.HasPrefix(line, "281") {
			p.gw.event("upstream_auth_failure", p.cfg.Name, strings.TrimSpace(line))
			err = fmt.Errorf("upstream authentication failed")
		}
	}
	if err != nil {
		c.Close()
		p.release(nil, false)
		return nil, err
	}
	return u, nil
}
func (p *provider) release(c *upstreamConn, reusable bool) {
	if c != nil {
		if reusable {
			_ = c.SetDeadline(time.Time{})
			p.mu.Lock()
			c.idleSince = time.Now()
			p.idle = append(p.idle, c)
			p.mu.Unlock()
		} else {
			c.Close()
		}
	}
	<-p.slots
	p.status()
}
func (g *gateway) close() {
	for _, p := range g.providers {
		p.mu.Lock()
		for _, c := range p.idle {
			c.Close()
		}
		p.idle = nil
		p.mu.Unlock()
	}
}
func (p *provider) accountBytes(n int64) {
	e := p.cfg.Economics
	if e == nil || e.Type != "block" || e.BlockTotalBytes <= 0 || n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bytes += n
	for _, x := range []int{25, 10, 5} {
		if !p.low[x] && (e.BlockUsedBaselineBytes+p.bytes)*100 >= e.BlockTotalBytes*int64(100-x) {
			p.low[x] = true
			p.gw.event("block_low", p.cfg.Name, fmt.Sprintf("%d%% remaining", x))
		}
	}
}
func (g *gateway) ordered(id string) []*provider {
	g.mu.Lock()
	d, ok := g.dates[id]
	g.mu.Unlock()
	a := attempt{TS: time.Now()}
	if ok {
		a.Date = &d
	}
	bucket := ageBucket(a)
	type ranked struct {
		p              *provider
		attempts, hits int64
	}
	var rs []ranked
	for _, p := range g.providers {
		r := ranked{p: p}
		pre := "usenet." + p.cfg.Name + ".age." + bucket + "."
		_ = g.db.QueryRow(`SELECT COALESCE(SUM(CASE WHEN counter=? THEN value END),0),COALESCE(SUM(CASE WHEN counter=? THEN value END),0) FROM counters WHERE counter IN (?,?)`, pre+"attempts", pre+"hits", pre+"attempts", pre+"hits").Scan(&r.attempts, &r.hits)
		g.engine.mu.Lock()
		r.attempts += g.engine.pending[pre+"attempts"]
		r.hits += g.engine.pending[pre+"hits"]
		g.engine.mu.Unlock()
		rs = append(rs, r)
	}
	sort.SliceStable(rs, func(i, j int) bool {
		bi := rs[i].p.cfg.Economics != nil && rs[i].p.cfg.Economics.Type == "block"
		bj := rs[j].p.cfg.Economics != nil && rs[j].p.cfg.Economics.Type == "block"
		if bi != bj {
			return !bi
		}
		if rs[i].attempts == 0 || rs[j].attempts == 0 {
			return rs[i].attempts > 0 && rs[j].attempts == 0
		}
		return float64(rs[i].hits)/float64(rs[i].attempts) > float64(rs[j].hits)/float64(rs[j].attempts)
	})
	out := make([]*provider, 0, len(rs))
	for _, r := range rs {
		out = append(out, r.p)
	}
	return out
}

// fetchProvider is the single provider-fetch boundary for a future read-through cache.
func (g *gateway) fetchProvider(p *provider, u *upstreamConn, client, cmd, arg string) ([]byte, attempt, error) {
	a := attempt{TS: time.Now(), Provider: p.cfg.Name, Client: client, Command: cmd, MsgID: arg}
	g.mu.Lock()
	if d, ok := g.dates[arg]; ok {
		a.Date = &d
	}
	g.mu.Unlock()
	if !strings.HasPrefix(arg, "<") {
		a.MsgID = ""
		a.ByNumber = true
	}
	u.statusRead = false
	_ = u.SetDeadline(time.Now().Add(30 * time.Second))
	_, err := fmt.Fprintf(u, "%s %s\r\n", cmd, arg)
	var line string
	if err == nil {
		line, err = u.r.ReadString('\n')
	}
	u.statusRead = err == nil
	if err == nil {
		u.reused = false
	}
	a.Latency = time.Since(a.TS).Milliseconds()
	if err != nil {
		a.Result = "error"
		if !u.reused {
			g.emit(a)
		}
		return nil, a, err
	}
	if len(line) < 3 {
		a.Result = "error"
		g.emit(a)
		return nil, a, fmt.Errorf("bad response")
	}
	a.Code, err = strconv.Atoi(line[:3])
	if err != nil {
		a.Result = "error"
		g.emit(a)
		return nil, a, err
	}
	data := []byte(line)
	expected := map[string]int{"ARTICLE": 220, "HEAD": 221, "BODY": 222, "STAT": 223}[cmd]
	switch {
	case a.Code == expected:
		a.Result = "hit"
		if cmd != "STAT" {
			header := cmd == "ARTICLE" || cmd == "HEAD"
			for {
				line, err = u.r.ReadString('\n')
				if err != nil {
					a.Result = "error"
					break
				}
				data = append(data, line...)
				if cmd == "ARTICLE" || cmd == "BODY" {
					a.Bytes += int64(len(line))
				}
				if header {
					if line == "\r\n" {
						header = false
					} else if len(line) >= 5 && strings.EqualFold(line[:5], "Date:") {
						if d, e := mail.ParseDate(strings.TrimSpace(line[5:])); e == nil {
							a.Date = &d
						}
					}
				}
				if line == ".\r\n" {
					break
				}
			}
		}
	case a.Code == 430 || a.Code == 423:
		a.Result = "miss"
	default:
		a.Result = "error"
	}
	if a.Date != nil && a.MsgID != "" {
		g.mu.Lock()
		g.dates[a.MsgID] = *a.Date
		g.mu.Unlock()
	}
	g.emit(a)
	p.accountBytes(a.Bytes)
	return data, a, err
}
func (g *gateway) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	fmt.Fprint(c, "200 NNTP gateway ready\r\n")
	user, client := "", ""
	var pin *provider
	var pinned *upstreamConn
	defer func() {
		if pinned != nil {
			pin.release(pinned, false)
		}
	}()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			fmt.Fprint(c, "500 Invalid command\r\n")
			continue
		}
		cmd := strings.ToUpper(f[0])
		if cmd == "QUIT" {
			fmt.Fprint(c, "205 closing connection\r\n")
			return
		}
		if cmd == "AUTHINFO" && len(f) == 3 {
			switch strings.ToUpper(f[1]) {
			case "USER":
				user = f[2]
				client = ""
				fmt.Fprint(c, "381 Password required\r\n")
			case "PASS":
				client = ""
				failedClient := ""
				for _, x := range g.cfg.Clients {
					if subtle.ConstantTimeCompare([]byte(user), []byte(x.Username)) != 1 {
						continue
					}
					failedClient = x.Username
					if subtle.ConstantTimeCompare([]byte(f[2]), []byte(x.Password)) == 1 {
						client = x.Username
						break
					}
				}
				if client == "" {
					if g.engine != nil {
						g.engine.recordAuthFail(failedClient)
					}
					fmt.Fprint(c, "481 Authentication rejected\r\n")
				} else {
					fmt.Fprint(c, "281 Authentication accepted\r\n")
				}
			default:
				fmt.Fprint(c, "500 Invalid AUTHINFO\r\n")
			}
			continue
		}
		if client == "" {
			fmt.Fprint(c, "480 Authentication required\r\n")
			continue
		}
		if cmd == "CAPABILITIES" {
			fmt.Fprint(c, "101 Capability list\r\nVERSION 2\r\nREADER\r\n.\r\n")
			continue
		}
		if cmd == "MODE" && len(f) == 2 && strings.EqualFold(f[1], "READER") {
			fmt.Fprint(c, "200 Reader mode\r\n")
			continue
		}
		if cmd == "GROUP" && len(f) == 2 {
			if pinned != nil {
				pin.release(pinned, false)
				pin = nil
				pinned = nil
			}
			for _, p := range g.ordered("") {
				if !p.permit() {
					continue
				}
				u, e := p.acquire()
				if e != nil {
					p.result(false)
					continue
				}
				_ = u.SetDeadline(time.Now().Add(30 * time.Second))
				_, e = fmt.Fprintf(u, "GROUP %s\r\n", f[1])
				var ans string
				if e == nil {
					ans, e = u.r.ReadString('\n')
				}
				if e != nil && u.reused {
					p.release(u, false)
					u, e = p.acquireConn(true)
					if e == nil {
						_ = u.SetDeadline(time.Now().Add(30 * time.Second))
						_, e = fmt.Fprintf(u, "GROUP %s\r\n", f[1])
						if e == nil {
							ans, e = u.r.ReadString('\n')
						}
					}
				}
				if e != nil {
					if u != nil {
						p.release(u, false)
					}
					p.result(false)
					continue
				}
				if strings.HasPrefix(ans, "211 ") {
					u.reused = false
					p.result(true)
					pin = p
					pinned = u
					fmt.Fprint(c, ans)
					break
				}
				p.release(u, true)
				p.result(!strings.HasPrefix(ans, "4") || strings.HasPrefix(ans, "411"))
				if strings.HasPrefix(ans, "411") {
					continue
				}
			}
			if pinned == nil {
				fmt.Fprint(c, "411 No such group or provider unavailable\r\n")
			}
			continue
		}
		if (cmd == "ARTICLE" || cmd == "BODY" || cmd == "HEAD" || cmd == "STAT") && len(f) <= 2 {
			arg := ""
			if len(f) == 2 {
				arg = f[1]
			}
			byID := strings.HasPrefix(arg, "<") && strings.HasSuffix(arg, ">")
			if !byID {
				if arg != "" {
					if _, e := strconv.ParseUint(arg, 10, 64); e != nil {
						fmt.Fprint(c, "501 Invalid article identifier\r\n")
						continue
					}
				}
				if pinned == nil {
					fmt.Fprint(c, "412 No group selected\r\n")
					continue
				}
				data, a, e := g.fetchProvider(pin, pinned, client, cmd, arg)
				pin.result(e == nil && a.Result != "error")
				if e != nil {
					pin.release(pinned, false)
					pin = nil
					pinned = nil
					fmt.Fprint(c, "503 Provider unavailable\r\n")
				} else {
					_, _ = c.Write(data)
				}
				continue
			}
			found := false
			cleanMiss := false
			allMiss := true
			for _, p := range g.ordered(arg) {
				if p.cfg.Economics != nil && p.cfg.Economics.Type == "block" && !allMiss {
					break
				}
				if !p.permit() {
					allMiss = false
					continue
				}
				u, e := p.acquire()
				if e != nil {
					g.emit(attempt{TS: time.Now(), Provider: p.cfg.Name, Client: client, Command: cmd, MsgID: arg, Result: "error"})
					p.result(false)
					allMiss = false
					continue
				}
				data, a, e := g.fetchProvider(p, u, client, cmd, arg)
				if e != nil && u.reused && !u.statusRead {
					p.release(u, false)
					u, e = p.acquireConn(true)
					if e != nil {
						g.emit(attempt{TS: time.Now(), Provider: p.cfg.Name, Client: client, Command: cmd, MsgID: arg, Result: "error"})
						p.result(false)
						allMiss = false
						continue
					}
					data, a, e = g.fetchProvider(p, u, client, cmd, arg)
				}
				good := e == nil && a.Result != "error"
				p.release(u, good)
				p.result(good)
				if !good {
					allMiss = false
					continue
				}
				if a.Result == "miss" {
					cleanMiss = true
				}
				if a.Result == "hit" {
					_, _ = c.Write(data)
					found = true
					break
				}
			}
			if !found {
				if cleanMiss {
					fmt.Fprint(c, "430 No such article\r\n")
				} else {
					fmt.Fprint(c, "503 Provider unavailable\r\n")
				}
			}
			continue
		}
		fmt.Fprint(c, "500 Command not supported\r\n")
	}
}
func printStatus(db *sql.DB, w io.Writer, listeners []listenerConfig) error {
	if len(listeners) == 0 {
		rows, err := db.Query(`SELECT provider FROM gateway_status ORDER BY provider`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var name string
			if err = rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			listeners = append(listeners, listenerConfig{Name: name})
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	for _, l := range listeners {
		var state, breaker string
		var used int
		err := db.QueryRow(`SELECT state,breaker,pool_in_use FROM gateway_status WHERE provider=?`, l.Name).Scan(&state, &breaker, &used)
		if err == sql.ErrNoRows {
			state = "down"
			breaker = "unknown"
		} else if err != nil {
			return err
		}
		var ts, kind, detail string
		_ = db.QueryRow(`SELECT ts,kind,detail FROM events WHERE provider=? ORDER BY rowid DESC LIMIT 1`, l.Name).Scan(&ts, &kind, &detail)
		fmt.Fprintf(w, "%s: state=%s breaker=%s pool_in_use=%d last_event=%s %s %s\n", l.Name, state, breaker, used, ts, kind, detail)
	}
	return nil
}
