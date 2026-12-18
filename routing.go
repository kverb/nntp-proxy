package main

import (
	"cmp"
	"slices"
	"time"
)

// Keep first-choice samples separate from rescues. A provider that only
// sees another provider's misses has a biased sample of article availability.
type history struct {
	hits, total           int64
	firstHits, firstTotal int64
}

func (h history) rate() float64 {
	if h.firstTotal >= 20 {
		return float64(h.firstHits) / float64(h.firstTotal)
	}
	if h.total == 0 {
		return -1
	}
	return float64(h.hits) / float64(h.total)
}

// Smooth small samples so one rescue cannot displace a proven primary.
func (h history) rank() float64 {
	n := h.total
	if h.firstTotal >= 20 {
		n = h.firstTotal
	}
	if n == 0 {
		return -1
	}
	return (h.rate()*float64(n) + 1) / float64(n+2)
}

type timing struct{ hit, miss time.Duration }
type route struct {
	p *provider
	h history
	timing
}

func (p *provider) block() bool { return p.cfg.Economics != nil && p.cfg.Economics.Type == "block" }

func (p *provider) loadHistory() {
	p.history = make(map[string]history)
	p.times = make(map[string]timing)
	for _, bucket := range ageLabels {
		key := "usenet." + p.cfg.Name + ".age." + bucket + "."
		var h history
		_ = p.gw.db.QueryRow(`SELECT
  COALESCE(SUM(CASE WHEN counter=? THEN value END),0),
  COALESCE(SUM(CASE WHEN counter=? THEN value END),0),
  COALESCE(SUM(CASE WHEN counter=? THEN value END),0),
  COALESCE(SUM(CASE WHEN counter=? THEN value END),0)
  FROM counters WHERE counter IN (?,?,?,?)`, key+"hits", key+"attempts", key+"first_hits", key+"first_total", key+"hits", key+"attempts", key+"first_hits", key+"first_total").Scan(&h.hits, &h.total, &h.firstHits, &h.firstTotal)
		p.history[bucket] = h
	}
}

func (g *gateway) ordered(id, cmd string) ([]route, string) {
	g.mu.Lock()
	d, ok := g.dates[id]
	g.mu.Unlock()
	a := attempt{TS: time.Now()}
	if ok {
		a.Date = &d
	}
	bucket := ageBucket(a)
	rs := make([]route, 0, len(g.providers))
	for _, p := range g.providers {
		p.mu.Lock()
		rs = append(rs, route{p, p.history[bucket], p.times[cmd]})
		p.mu.Unlock()
	}
	slices.SortStableFunc(rs, func(a, b route) int {
		if a.p.block() != b.p.block() {
			if a.p.block() {
				return 1
			}
			return -1
		}
		return cmp.Compare(b.h.rank(), a.h.rank())
	})
	return rs, bucket
}

func smooth(old, sample time.Duration) time.Duration {
	if old == 0 {
		return sample
	}
	return old + (sample-old)/8
}

func (p *provider) observe(bucket, cmd string, first, hit bool, elapsed time.Duration) {
	p.mu.Lock()
	h := p.history[bucket]
	t := p.times[cmd]
	h.total++
	if hit {
		h.hits++
		t.hit = smooth(t.hit, elapsed)
	} else {
		t.miss = smooth(t.miss, elapsed)
	}
	if first {
		h.firstTotal++
		if hit {
			h.firstHits++
		}
	}
	if p.history == nil {
		p.history = make(map[string]history)
		p.times = make(map[string]timing)
	}
	p.history[bucket] = h
	p.times[cmd] = t
	p.mu.Unlock()
	if first {
		key := "usenet." + p.cfg.Name + ".age." + bucket + "."
		p.gw.engine.Inc(key+"first_total", 1)
		if hit {
			p.gw.engine.Inc(key+"first_hits", 1)
		}
	}
}

// Break-even wait assuming a miss requires returning to the preferred
// provider: hitTime + missTime*(1-p)/p - primaryHitTime.
// Elapsed queue time is a conservative signal of sustained contention.
func overflowDelay(primary, alt route) time.Duration {
	prob := alt.h.rate()
	if alt.h.total < 20 && alt.h.firstTotal < 20 {
		return 500 * time.Millisecond
	}
	// Rescue-only history can be all misses. Permit a conservative trial
	// under sustained load until we have independent first-choice samples.
	if alt.h.firstTotal < 20 && prob < 0.1 {
		return time.Second
	}
	if prob <= 0 {
		return 15 * time.Second
	}
	hit, miss, base := alt.hit, alt.miss, primary.hit
	if hit == 0 {
		hit = 100 * time.Millisecond
	}
	if miss == 0 {
		miss = 100 * time.Millisecond
	}
	if base == 0 {
		base = 100 * time.Millisecond
	}
	delay := float64(hit-base) + float64(miss)*(1-prob)/prob
	return time.Duration(max(float64(10*time.Millisecond), min(delay, float64(15*time.Second))))
}

// Try at most one overflow provider. On a miss the preferred provider
// stays at the front of the remaining list. Never speculate on block quota.
func choose(rs []route, client string, budget *time.Duration, overflow bool) (int, *upstreamConn, error) {
	primary := rs[0]
	wait := *budget
	best := 0
	if overflow && len(rs) > 1 && !primary.p.block() && primary.p.pool.full() {
		for i := 1; i < len(rs) && !rs[i].p.block(); i++ {
			other := rs[i].p
			delay := overflowDelay(primary, rs[i])
			if delay >= wait || other.pool == primary.p.pool || other.blocked() || other.pool.full() {
				continue
			}
			wait, best = delay, i
		}
	}
	u, err := primary.p.acquire(client, wait, budget)
	if err != errBusy {
		return 0, u, err
	}

	if best != 0 {
		u, err = rs[best].p.acquire(client, 0, budget)
		if err != errBusy && err != errBenched {
			return best, u, err
		}

		u, err = primary.p.acquire(client, *budget, budget)
		if err != errBusy {
			return 0, u, err
		}
	}
	s := primary.p.pool
	s.mu.Lock()
	s.timeouts++
	s.mu.Unlock()
	return 0, nil, errBusy
}
