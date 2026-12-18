package main

import (
	"log"
	"math/rand/v2"
	"net/url"
	"strings"
	"time"
)

type recoveryKey struct {
	missed *provider
	bucket string // empty means all ages
}
type recoveryCounts struct{ hits, attempts int64 }

// Use a separate namespace so provider reports don't treat pairs as providers.
// Escape the delimiter since listener names may contain arbitrary punctuation.
func recoveryPrefix(candidate, missed *provider, bucket string) string {
	return "recovery/" + url.PathEscape(candidate.cfg.Name) + "/after/" + url.PathEscape(missed.cfg.Name) + "/" + bucket + "/"
}

// Restore only configured pairs. All further reads use the provider's memory
// under its existing mutex, and the normal minute flush persists increments.
func (g *gateway) loadRecovery() {
	rows, err := g.db.Query(`SELECT counter,SUM(value) FROM counters WHERE counter GLOB 'recovery/*' GROUP BY counter`)
	if err != nil {
		log.Printf("load recovery: %v", err)
		return
	}
	defer rows.Close()
	totals := map[string]int64{}
	for rows.Next() {
		var name string
		var n int64
		if err := rows.Scan(&name, &n); err != nil {
			log.Printf("load recovery: %v", err)
			return
		}
		totals[name] = n
	}
	if err := rows.Err(); err != nil {
		log.Printf("load recovery: %v", err)
		return
	}
	if len(totals) == 0 {
		return
	}
	for _, p := range g.providers {
		for _, prev := range g.providers {
			if prev == p {
				continue
			}
			for _, bucket := range ageLabels {
				prefix := recoveryPrefix(p, prev, bucket)
				if n := totals[prefix+"attempts"]; n > 0 {
					p.addRecovery(prev, bucket, recoveryCounts{totals[prefix+"hits"], n})
				}
			}
		}
	}
}

// Caller owns p.mu or is initializing the gateway.
func (p *provider) addRecovery(prev *provider, bucket string, delta recoveryCounts) {
	if p.recovery == nil {
		p.recovery = make(map[recoveryKey]recoveryCounts)
	}
	for _, age := range []string{"", bucket} {
		key := recoveryKey{prev, age}
		n := p.recovery[key]
		n.attempts += delta.attempts
		n.hits += delta.hits
		p.recovery[key] = n
	}
}

func (p *provider) observeRecovery(misses []*provider, bucket string, hit bool) {
	if len(misses) == 0 {
		return
	}
	delta := recoveryCounts{attempts: 1}
	if hit {
		delta.hits = 1
	}
	p.mu.Lock()
	for _, prev := range misses {
		p.addRecovery(prev, bucket, delta)
	}
	p.mu.Unlock()
	// Store only age-specific observations. All-age totals are reconstructed
	// from the same rows on startup, so a flush cannot split the two.
	for _, prev := range misses {
		prefix := recoveryPrefix(p, prev, bucket)
		e := p.gw.engine
		e.mu.Lock()
		e.pending[prefix+"attempts"]++
		if hit {
			e.pending[prefix+"hits"]++
		}
		e.mu.Unlock()
	}
}

func (p *provider) backbone() string {
	if p.cfg.Economics == nil {
		return ""
	}
	return strings.TrimSpace(p.cfg.Economics.Backbone)
}

func recoveryPrior(a, b *provider) float64 {
	x, y := a.backbone(), b.backbone()
	switch {
	case x == "" || y == "":
		return .25
	case strings.EqualFold(x, y):
		return .05
	default:
		return .4
	}
}

// Start with 20 pseudo-observations. Allow evidence from other age buckets
// to refine the prior without counting the current bucket twice.
func (p *provider) recoveryProbability(misses []*provider, bucket string) float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	probability := 1.0
	for _, prev := range misses {
		all := p.recovery[recoveryKey{prev, ""}]
		local := p.recovery[recoveryKey{prev, bucket}]
		prior := (20*recoveryPrior(prev, p) + float64(all.hits-local.hits)) / (20 + float64(all.attempts-local.attempts))
		estimate := (20*prior + float64(local.hits)) / (20 + float64(local.attempts))
		// Prior misses are correlated. Use the strongest negative evidence
		// instead of multiplying probabilities as if misses were independent.
		probability = min(probability, estimate)
	}
	return probability
}

func (s *connectionPool) estimatedWait(service time.Duration) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used < s.limit {
		return 0
	}
	workers := s.limit - s.pinned - s.active[""]
	if workers <= 0 {
		return 15 * time.Second
	}
	return service * time.Duration(1+len(s.queue)) / time.Duration(workers)
}

func (r route) recoveryCost(misses []*provider, bucket string, pinned *provider) float64 {
	p := r.p.recoveryProbability(misses, bucket)
	hit, miss := r.hit, r.miss
	if hit <= 0 {
		hit = 100 * time.Millisecond
	}
	if miss <= 0 {
		miss = 100 * time.Millisecond
	}
	var wait time.Duration
	if pinned != r.p {
		wait = r.p.pool.estimatedWait(hit)
	}
	return (float64(wait) + p*float64(hit) + (1-p)*float64(miss)) / p
}

// Only move the next choice. Re-evaluate the remaining tier after each
// result, preserving the original primary order for ties.
func selectRecovery(rs []route, misses []*provider, bucket string, pinned *provider, explore bool) {
	best := -1
	var cost float64
	available := 0
	for i, r := range rs {
		if r.p.block() != rs[0].p.block() {
			break
		}
		if r.p != pinned && r.p.blocked() {
			continue
		}
		if explore && (r.p == pinned || !r.p.pool.full()) {
			available++
			if rand.IntN(available) == 0 {
				best = i
			}
			continue
		}
		if available > 0 {
			continue
		}
		c := r.recoveryCost(misses, bucket, pinned)
		if best < 0 || c < cost {
			best, cost = i, c
		}
	}
	promote(rs, best)
}

// A timeout or open circuit suggests a shared outage, but says nothing
// about article availability. Prefer an independent path for the next try.
func preferIndependent(rs []route, failed *provider) {
	name := failed.backbone()
	if name == "" || len(rs) < 2 {
		return
	}
	for i, r := range rs {
		if r.p.block() != rs[0].p.block() {
			return
		}
		if !strings.EqualFold(name, r.p.backbone()) && !r.p.blocked() {
			promote(rs, i)
			return
		}
	}
}

func promote(rs []route, i int) {
	if i <= 0 {
		return
	}
	next := rs[i]
	copy(rs[1:i+1], rs[:i])
	rs[0] = next
}
