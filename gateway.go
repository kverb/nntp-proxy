package main

import (
	"bufio"
	"crypto/subtle"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/mail"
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
	client     string
	r          *bufio.Reader
	idleSince  time.Time
	reused     bool
	statusRead bool
}
type provider struct {
	// Only the status publisher accesses the last persisted snapshot.
	lastState, lastBreaker, lastDetails string
	lastUsed                            int
	cfg                                 listenerConfig
	gw                                  *gateway
	pool                                *connectionPool
	history                             map[string]history
	recovery                            map[recoveryKey]recoveryCounts
	times                               map[string]timing
	mu                                  sync.Mutex

	failures int
	until    time.Time
	probe    bool
	down     bool
	low      map[int]bool
	bytes    int64
}
type gateway struct {
	cfg        config
	db         *sql.DB
	engine     *counterEngine
	emit       func(attempt)
	providers  []*provider
	mu         sync.Mutex
	stop, done chan struct{}
	dates      map[string]time.Time
}

func newGateway(c config, db *sql.DB, engine *counterEngine, emit func(attempt)) *gateway {
	g := &gateway{cfg: c, db: db, engine: engine, emit: emit, dates: map[string]time.Time{}}
	pools := make(map[[2]string]*connectionPool)
	for _, l := range c.Listeners {
		n := defaultPoolCap
		if l.Economics != nil && l.Economics.MaxConnections > 0 {
			n = l.Economics.MaxConnections
		}
		key := [2]string{strings.ToLower(l.Upstream), l.Username}
		pool := pools[key]
		if pool == nil {
			pool = newPool(n)
			pools[key] = pool
		} else {
			pool.limit = min(pool.limit, n)
		}
		p := &provider{cfg: l, gw: g, pool: pool, low: map[int]bool{}}
		p.loadHistory()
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
	}
	g.loadRecovery()
	g.stop = make(chan struct{})
	g.done = make(chan struct{})
	initial := append([]*provider(nil), g.providers...)
	for _, p := range initial {
		p.status()
	}
	go func() {
		defer close(g.done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-g.stop:
				return
			case <-ticker.C:
				for _, p := range initial {
					p.status()
				}
			}
		}
	}()
	return g
}
func (g *gateway) event(kind, provider, detail string) {
	if _, e := g.db.Exec(`INSERT INTO events(ts,kind,provider,detail) VALUES(?,?,?,?)`, time.Now().UTC().Format(time.RFC3339Nano), kind, provider, detail); e != nil {
		fmt.Printf("event: %v\n", e)
	}
}
func (p *provider) status() {
	p.mu.Lock()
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
	p.mu.Unlock()
	s := p.pool
	s.mu.Lock()
	used := s.used
	waiting := make(map[string]int)
	for _, w := range s.queue {
		waiting[w.client]++
	}
	details, _ := json.Marshal(map[string]any{
		"limit": s.limit, "idle": len(s.idle), "pinned": s.pinned, "waiting": len(s.queue),
		"active_by_client": s.active, "waiting_by_client": waiting,
		"waits": s.waits, "wait_ms": s.waitTime.Milliseconds(), "timeouts": s.timeouts,
	})
	s.mu.Unlock()
	if state == p.lastState && breaker == p.lastBreaker && used == p.lastUsed && string(details) == p.lastDetails {
		return
	}
	tx, err := p.gw.db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()
	_, err = tx.Exec(`INSERT INTO gateway_status VALUES(?,?,?,?) ON CONFLICT(provider) DO UPDATE SET state=excluded.state,breaker=excluded.breaker,pool_in_use=excluded.pool_in_use`, p.cfg.Name, state, breaker, used)
	if err != nil {
		return
	}
	_, err = tx.Exec(`INSERT OR REPLACE INTO pool_status VALUES(?,?)`, p.cfg.Name, string(details))
	if err == nil && tx.Commit() == nil {
		p.lastState, p.lastBreaker, p.lastUsed, p.lastDetails = state, breaker, used, string(details)
	}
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
	if !p.until.IsZero() && !p.probe {
		return
	} // Ignore late completions while open.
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
}
func (p *provider) dial(client string) (*upstreamConn, error) {
	host, _, err := net.SplitHostPort(p.cfg.Upstream)
	if err != nil {
		p.pool.put(client, nil)
		return nil, err
	}
	c, err := dialUpstream(p.cfg.Upstream, host)
	if err != nil {
		p.pool.put(client, nil)
		return nil, err
	}
	u := &upstreamConn{client: client, Conn: c, r: bufio.NewReader(c)}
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
		p.pool.put(client, nil)
		return nil, err
	}
	return u, nil
}
func (g *gateway) close() {
	close(g.stop)
	<-g.done
	for _, p := range g.providers {
		s := p.pool
		s.mu.Lock()
		for _, c := range s.idle {
			c.Close()
		}
		s.idle = nil
		s.mu.Unlock()
		p.status()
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

// fetchProvider is the single provider-fetch boundary for a future read-through cache.
func (g *gateway) fetchProvider(p *provider, u *upstreamConn, client, cmd, arg string, buf *[]byte) ([]byte, attempt, error) {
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
	data := append((*buf)[:0], line...)
	expected := map[string]int{"ARTICLE": 220, "HEAD": 221, "BODY": 222, "STAT": 223}[cmd]
	switch {
	case a.Code == expected:
		a.Result = "hit"
		if cmd != "STAT" {
			header := cmd == "ARTICLE" || cmd == "HEAD"
			for {
				if !header {
					data, err = readBody(u.r, data, &a.Bytes, cmd != "HEAD")
					if err != nil {
						a.Result = "error"
					}
					break
				}
				line, err = u.r.ReadString('\n')
				if err != nil {
					a.Result = "error"
					break
				}
				data = append(data, line...)
				if cmd == "ARTICLE" {
					a.Bytes += int64(len(line))
				}
				if line == "\r\n" {
					header = false
				} else if len(line) >= 5 && strings.EqualFold(line[:5], "Date:") {
					if d, e := mail.ParseDate(strings.TrimSpace(line[5:])); e == nil {
						a.Date = &d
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
	*buf = data
	return data, a, err
}
func (g *gateway) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	fmt.Fprint(c, "200 NNTP gateway ready\r\n")
	user, client := "", ""
	var group groupSession
	defer group.close()
	for {
		if group.conn != nil {
			_ = c.SetReadDeadline(time.Now().Add(time.Minute))
		}
		line, err := r.ReadString('\n')
		if group.conn != nil {
			_ = c.SetReadDeadline(time.Time{})
		}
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
				group.close()
				user = f[2]
				client = ""
				fmt.Fprint(c, "381 Password required\r\n")
			case "PASS":
				group.close()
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
			group.close()
			routes, _ := g.ordered("", "GROUP")
			budget := 15 * time.Second
			unavailable := false
			for _, candidate := range routes {
				p := candidate.p
				if unavailable && p.block() {
					break
				}
				_, u, e := choose([]route{candidate}, client, &budget, false)
				if e != nil {
					unavailable = true
					if e != errBusy && e != errBenched {
						p.result(false)
					}
					continue
				}
				_ = u.SetDeadline(time.Now().Add(30 * time.Second))
				_, e = fmt.Fprintf(u, "GROUP %s\r\n", f[1])
				var ans string
				if e == nil {
					ans, e = u.r.ReadString('\n')
				}
				if e != nil && u.reused {
					u, e = p.retry(u)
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
					unavailable = true
					p.result(false)
					continue
				}
				if strings.HasPrefix(ans, "211 ") {
					u.reused = false
					p.result(true)
					group = groupSession{p, u}
					p.pool.pin(1)
					fmt.Fprint(c, ans)
					break
				}
				p.release(u, true)
				p.result(!strings.HasPrefix(ans, "4") || strings.HasPrefix(ans, "411"))
				if !strings.HasPrefix(ans, "411") {
					unavailable = true
				}
			}
			if group.conn == nil && unavailable {
				fmt.Fprint(c, "503 Provider unavailable\r\n")
			} else if group.conn == nil {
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
				if group.conn == nil {
					fmt.Fprint(c, "412 No group selected\r\n")
					continue
				}
				buf := articleBuffers.Get().(*[]byte)
				data, a, e := g.fetchProvider(group.p, group.conn, client, cmd, arg, buf)
				group.p.result(e == nil && a.Result != "error")
				if e != nil {
					group.close()
					fmt.Fprint(c, "503 Provider unavailable\r\n")
				} else {
					_, _ = c.Write(data)
				}
				recycle(buf)
				continue
			}
			if !g.byID(c, client, cmd, arg, &group) {
				return
			}
			continue
		}
		fmt.Fprint(c, "500 Command not supported\r\n")
	}
}
func (g *gateway) byID(c net.Conn, client, cmd, arg string, group *groupSession) bool {
	buf := articleBuffers.Get().(*[]byte)
	defer recycle(buf)
	busy := false
	var misses []*provider
	explorationPending := true
	allMiss := true
	routes, bucket := g.ordered(arg, cmd)
	budget := 15 * time.Second

	overflow := !g.cfg.DisableOverflow
	for len(routes) > 0 {
		if routes[0].p.block() && !allMiss {
			break
		}
		if len(misses) > 0 && len(routes) > 1 && routes[0].p.block() == routes[1].p.block() {
			explore := explorationPending && rand.IntN(100) == 0
			explorationPending = false
			selectRecovery(routes, misses, bucket, group.p, explore)
		}
		var u *upstreamConn
		var e error
		idx := 0
		borrowed := true
		started := time.Now()
		if group.conn != nil && routes[0].p == group.p {
			u = group.conn
			borrowed = false
		} else {
			idx, u, e = choose(routes, client, &budget, len(misses) == 0 && overflow)
			if idx != 0 {
				overflow = false
			}
		}
		p := routes[idx].p
		routes = append(routes[:idx], routes[idx+1:]...)
		if e == errBusy || e == errBenched {
			if e == errBenched && len(misses) == 0 {
				preferIndependent(routes, p)
			}
			busy = busy || e == errBusy
			allMiss = false
			continue
		}
		var data []byte
		var a attempt
		if e == nil {
			started = time.Now()
			data, a, e = g.fetchProvider(p, u, client, cmd, arg, buf)
			if e != nil && u.reused && !u.statusRead {
				u, e = p.retry(u)
				if e == nil {
					data, a, e = g.fetchProvider(p, u, client, cmd, arg, buf)
				}
			}
		}
		if u == nil {
			g.emit(attempt{TS: started, Provider: p.cfg.Name, Client: client, Command: cmd, MsgID: arg, Result: "error"})
		}
		good := e == nil && a.Result != "error"
		if borrowed && u != nil {
			p.release(u, good)
		} else if !borrowed && !good {
			group.close()
		}
		p.result(good)
		if !good {
			var timeout net.Error
			if len(misses) == 0 && errors.As(e, &timeout) && timeout.Timeout() {
				preferIndependent(routes, p)
			}
			allMiss = false
			continue
		}
		p.observe(bucket, cmd, len(misses) == 0, a.Result == "hit", time.Since(started))
		p.observeRecovery(misses, bucket, a.Result == "hit")
		if a.Result == "miss" {
			misses = append(misses, p)
			continue
		}
		_, err := c.Write(data)
		return err == nil
	}
	if len(misses) > 0 && !busy {
		_, err := fmt.Fprint(c, "430 No such article\r\n")
		return err == nil
	}
	_, err := fmt.Fprint(c, "503 Provider unavailable\r\n")
	return err == nil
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
		var ts, kind, detail, pool string
		_ = db.QueryRow(`SELECT details FROM pool_status WHERE provider=?`, l.Name).Scan(&pool)
		_ = db.QueryRow(`SELECT ts,kind,detail FROM events WHERE provider=? ORDER BY rowid DESC LIMIT 1`, l.Name).Scan(&ts, &kind, &detail)
		fmt.Fprintf(w, "%s: state=%s breaker=%s pool_in_use=%d pool=%s last_event=%s %s %s\n", l.Name, state, breaker, used, pool, ts, kind, detail)
	}
	return nil
}
