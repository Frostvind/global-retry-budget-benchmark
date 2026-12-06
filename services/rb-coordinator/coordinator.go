/*
 * Global Retry Budget Benchmark
 * File: coordinator.go
 * Description: Holds the global retry budget: the token buckets and the equal,
 * FCFS and adaptive strategies.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"sync"
	"time"
)

const (
	PolicyEqual = "equal"

	PolicyFCFS = "fcfs"

	PolicyAdaptive = "adaptive"

	PolicyShared = "shared"

	PolicyPartitioned = "partitioned"
)

func usesSharedBucket(policy string) bool { return policy == PolicyShared || policy == PolicyFCFS }

type AdaptParams struct {
	Window   time.Duration
	Update   time.Duration
	Prior    float64
	Epsilon  float64
	MinShare float64
}

type Config struct {
	RunID       string
	Policy      string
	Beta        float64
	Capacity    float64
	Nodes       []string
	InitialFull bool
	Adapt       AdaptParams
}

type Bucket struct {
	Name     string  `json:"name"`
	Rate     float64 `json:"rate"`
	Cap      float64 `json:"cap"`
	Tokens   float64 `json:"tokens"`
	Granted  int64   `json:"granted"`
	Denied   int64   `json:"denied"`
	Refill   float64 `json:"refill"`
	Overflow float64 `json:"overflow"`
	last     time.Time
}

func (bucket *Bucket) refill(now time.Time) {
	if dt := now.Sub(bucket.last).Seconds(); dt > 0 {
		add := bucket.Rate * dt
		bucket.Refill += add
		if over := bucket.Tokens + add - bucket.Cap; over > 0 {
			bucket.Overflow += over
			bucket.Tokens = bucket.Cap
		} else {
			bucket.Tokens += add
		}
	}
	if now.After(bucket.last) {
		bucket.last = now
	}
}

type AcquireRequest struct {
	Node     string `json:"node"`
	Edge     string `json:"edge"`
	Workflow string `json:"workflow"`
	Scope    string `json:"scope"`
	Purpose  string `json:"purpose"`
	Call     int    `json:"call"`
	Attempt  int    `json:"attempt"`
}

type EdgeCounts struct {
	Edge     string `json:"edge"`
	Attempts int    `json:"attempts"`
	Failures int    `json:"failures"`
}

type Report struct {
	Node   string       `json:"node"`
	Run    string       `json:"run"`
	Seq    int          `json:"seq"`
	SentAt string       `json:"sent_at"`
	Edges  []EdgeCounts `json:"edges"`
}

type receivedReport struct {
	at time.Time
	Report
}

type AcquireResult struct {
	Granted    bool    `json:"granted"`
	Bucket     string  `json:"bucket"`
	TokensLeft float64 `json:"tokens_left"`
	Error      string  `json:"error,omitempty"`
}

type Coordinator struct {
	mu      sync.Mutex
	cfg     Config
	now     func() time.Time
	buckets []*Bucket
	byNode  map[string]*Bucket
	granted int64
	denied  int64
	initial float64
	reports []receivedReport
	updates int
	seq     uint64
	ledger  *json.Encoder
}

func New(configuration Config, now func() time.Time, ledger io.Writer) (*Coordinator, error) {
	if configuration.Beta < 0 || configuration.Capacity < 0 {
		return nil, fmt.Errorf("beta and capacity must be >= 0")
	}
	c := &Coordinator{cfg: configuration, now: now, byNode: map[string]*Bucket{}, ledger: json.NewEncoder(ledger)}
	t := now()
	fill := func(capacity float64) float64 {
		if configuration.InitialFull {
			return capacity
		}
		return 0
	}
	switch configuration.Policy {
	case PolicyShared, PolicyFCFS:
		b := &Bucket{Name: "global", Rate: configuration.Beta, Cap: configuration.Capacity, Tokens: fill(configuration.Capacity), last: t}
		c.buckets = []*Bucket{b}
		for _, n := range configuration.Nodes {
			c.byNode[n] = b
		}
	case PolicyPartitioned, PolicyEqual, PolicyAdaptive:
		if len(configuration.Nodes) == 0 {
			return nil, fmt.Errorf("policy %s needs RB_NODES", configuration.Policy)
		}
		if configuration.Policy == PolicyAdaptive {
			if err := configuration.Adapt.validate(len(configuration.Nodes)); err != nil {
				return nil, err
			}
		}
		n := float64(len(configuration.Nodes))
		for _, node := range configuration.Nodes {
			b := &Bucket{Name: node, Rate: configuration.Beta / n, Cap: configuration.Capacity / n, Tokens: fill(configuration.Capacity / n), last: t}
			c.buckets = append(c.buckets, b)
			c.byNode[node] = b
		}
	default:
		return nil, fmt.Errorf("unknown policy %q", configuration.Policy)
	}
	for _, b := range c.buckets {
		c.initial += b.Tokens
	}
	record := map[string]any{"rb": "config", "ts": formatTimestamp(t), "run": configuration.RunID, "policy": configuration.Policy,
		"beta": configuration.Beta, "capacity": configuration.Capacity, "nodes": configuration.Nodes, "initial_full": configuration.InitialFull, "buckets": c.copyBuckets()}
	if configuration.Policy == PolicyAdaptive {
		record["adapt"] = map[string]any{"window_ms": configuration.Adapt.Window.Milliseconds(), "update_ms": configuration.Adapt.Update.Milliseconds(),
			"prior": configuration.Adapt.Prior, "epsilon": configuration.Adapt.Epsilon, "min_share": configuration.Adapt.MinShare}
	}
	c.log(record)
	return c, nil
}

func (p AdaptParams) validate(n int) error {
	switch {
	case p.Window <= 0 || p.Update <= 0:
		return fmt.Errorf("adaptive window and update interval must be > 0")
	case !(p.Prior > 0) || !(p.Epsilon > 0):
		return fmt.Errorf("adaptive prior and epsilon must be > 0")
	case !(p.MinShare >= 0) || float64(n)*p.MinShare > 1:
		return fmt.Errorf("adaptive minimum share must be in [0, 1/N]")
	}
	return nil
}

func (coordinator *Coordinator) bucketFor(node string) *Bucket {
	if b, ok := coordinator.byNode[node]; ok {
		return b
	}

	if usesSharedBucket(coordinator.cfg.Policy) && len(coordinator.cfg.Nodes) == 0 {
		return coordinator.buckets[0]
	}
	return nil
}

func (coordinator *Coordinator) Acquire(request AcquireRequest) AcquireResult {
	return coordinator.AcquireAt(request, time.Time{})
}

func (coordinator *Coordinator) AcquireAt(request AcquireRequest, receivedAt time.Time) AcquireResult {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	t := coordinator.now()
	record := map[string]any{"rb": "acquire", "ts": formatTimestamp(t), "run": coordinator.cfg.RunID, "node": request.Node, "edge": request.Edge,
		"wf": request.Workflow, "scope": request.Scope, "purpose": request.Purpose, "call": request.Call, "attempt": request.Attempt}
	if !receivedAt.IsZero() {
		record["server_us"] = time.Since(receivedAt).Microseconds()
	}
	b := coordinator.bucketFor(request.Node)
	if b == nil {
		coordinator.denied++
		res := AcquireResult{Error: fmt.Sprintf("unknown node %q", request.Node)}
		record["granted"], record["error"] = false, res.Error
		coordinator.log(record)
		return res
	}
	b.refill(t)
	before := b.Tokens
	granted := b.Tokens >= 1
	if granted {
		b.Tokens--
		b.Granted++
		coordinator.granted++
	} else {
		b.Denied++
		coordinator.denied++
	}
	record["bucket"], record["granted"], record["tokens_before"], record["tokens_after"] = b.Name, granted, before, b.Tokens
	coordinator.log(record)
	return AcquireResult{Granted: granted, Bucket: b.Name, TokensLeft: b.Tokens}
}

func (coordinator *Coordinator) Reallocate(shares map[string]float64) error {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	return coordinator.reallocate(shares, "manual", coordinator.now())
}

func (coordinator *Coordinator) reallocate(shares map[string]float64, reason string, t time.Time) error {
	if coordinator.cfg.Policy != PolicyPartitioned && coordinator.cfg.Policy != PolicyAdaptive {
		return fmt.Errorf("reallocation is not allowed for the %s policy", coordinator.cfg.Policy)
	}
	if len(shares) != len(coordinator.buckets) {
		return fmt.Errorf("got %d shares for %d nodes", len(shares), len(coordinator.buckets))
	}
	sum := 0.0
	for node, s := range shares {
		if _, ok := coordinator.byNode[node]; !ok {
			return fmt.Errorf("unknown node %q", node)
		}
		if s < 0 || math.IsNaN(s) {
			return fmt.Errorf("share for %q must be >= 0", node)
		}
		sum += s
	}
	if math.Abs(sum-1) > 1e-9 {
		return fmt.Errorf("shares sum to %v, want 1", sum)
	}

	total := 0.0
	for _, b := range coordinator.buckets {
		b.refill(t)
		total += b.Tokens
	}
	before := coordinator.copyBuckets()
	excess, room := 0.0, 0.0
	for _, b := range coordinator.buckets {
		s := shares[b.Name]
		b.Rate, b.Cap = s*coordinator.cfg.Beta, s*coordinator.cfg.Capacity
		if b.Tokens > b.Cap {
			excess += b.Tokens - b.Cap
			b.Tokens = b.Cap
		}
		room += b.Cap - b.Tokens
	}
	moved := excess
	if excess > 0 {
		for _, b := range coordinator.buckets {
			if room > 0 {
				b.Tokens += excess * (b.Cap - b.Tokens) / room
			} else {
				b.Tokens += excess * shares[b.Name]
			}
		}
	}
	after := 0.0
	for _, b := range coordinator.buckets {
		after += b.Tokens
	}
	coordinator.log(map[string]any{"rb": "realloc", "ts": formatTimestamp(t), "run": coordinator.cfg.RunID, "reason": reason, "shares": shares,
		"total_tokens": total, "total_after": after, "moved": moved, "before": before, "after": coordinator.copyBuckets()})
	return nil
}

func (coordinator *Coordinator) ReportAt(r Report, receivedAt time.Time) error {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	var err error
	switch {
	case coordinator.bucketFor(r.Node) == nil:
		err = fmt.Errorf("unknown node %q", r.Node)
	case r.Run != coordinator.cfg.RunID:
		err = fmt.Errorf("report for run %q, coordinator run is %q", r.Run, coordinator.cfg.RunID)
	default:
		for _, e := range r.Edges {
			if e.Attempts < 0 || e.Failures < 0 || e.Failures > e.Attempts {
				err = fmt.Errorf("invalid counts for %s: %d failures of %d attempts", e.Edge, e.Failures, e.Attempts)
				break
			}
		}
	}
	record := map[string]any{"rb": "report", "ts": formatTimestamp(receivedAt), "run": coordinator.cfg.RunID, "node": r.Node, "report_run": r.Run,
		"seq": r.Seq, "sent_at": r.SentAt, "edges": r.Edges, "accepted": err == nil}
	if err != nil {
		record["error"] = err.Error()
	}
	coordinator.log(record)
	if err == nil && coordinator.cfg.Policy == PolicyAdaptive {
		coordinator.reports = append(coordinator.reports, receivedReport{at: receivedAt, Report: r})
	}
	return err
}

func (coordinator *Coordinator) Report(r Report) error {
	return coordinator.ReportAt(r, coordinator.now())
}

type NodeAlloc struct {
	Node     string       `json:"node"`
	Attempts int          `json:"attempts"`
	Failures int          `json:"failures"`
	Raw      *float64     `json:"raw"`
	Smoothed float64      `json:"smoothed"`
	Weight   float64      `json:"weight"`
	Share    float64      `json:"share"`
	Edges    []EdgeCounts `json:"edges"`
}

func AdaptiveShares(nodes []string, observations map[string][]EdgeCounts, p AdaptParams) (overallFailureRate float64, out []NodeAlloc) {
	totalAttempts, totalFailures := 0, 0
	for _, n := range nodes {
		a := NodeAlloc{Node: n, Edges: observations[n]}
		for _, e := range observations[n] {
			a.Attempts += e.Attempts
			a.Failures += e.Failures
		}
		totalAttempts += a.Attempts
		totalFailures += a.Failures
		out = append(out, a)
	}
	if totalAttempts > 0 {
		overallFailureRate = float64(totalFailures) / float64(totalAttempts)
	}
	totalWeight := 0.0
	for i := range out {
		a := &out[i]
		if a.Attempts > 0 {
			r := float64(a.Failures) / float64(a.Attempts)
			a.Raw = &r
		}
		a.Smoothed = (float64(a.Failures) + p.Prior*overallFailureRate) / (float64(a.Attempts) + p.Prior)
		a.Weight = p.Epsilon + a.Smoothed
		totalWeight += a.Weight
	}
	free := 1 - float64(len(nodes))*p.MinShare
	for i := range out {
		out[i].Share = p.MinShare + free*out[i].Weight/totalWeight
	}
	return overallFailureRate, out
}

func (coordinator *Coordinator) Update() error {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.cfg.Policy != PolicyAdaptive {
		return fmt.Errorf("updates need the adaptive policy")
	}
	t := coordinator.now()
	cut := t.Add(-coordinator.cfg.Adapt.Window)
	kept := coordinator.reports[:0]
	for _, r := range coordinator.reports {
		if r.at.After(cut) {
			kept = append(kept, r)
		}
	}
	coordinator.reports = kept

	type key struct{ node, edge string }
	sums := map[key]*EdgeCounts{}
	observations := map[string][]EdgeCounts{}
	var included []map[string]any
	for _, r := range coordinator.reports {
		if r.at.After(t) {
			continue
		}
		included = append(included, map[string]any{"node": r.Node, "seq": r.Seq, "ts": formatTimestamp(r.at)})
		for _, e := range r.Edges {
			k := key{r.Node, e.Edge}
			if sums[k] == nil {
				sums[k] = &EdgeCounts{Edge: e.Edge}
			}
			sums[k].Attempts += e.Attempts
			sums[k].Failures += e.Failures
		}
	}
	for k, e := range sums {
		observations[k.node] = append(observations[k.node], *e)
	}
	for _, es := range observations {
		sort.Slice(es, func(i, j int) bool { return es[i].Edge < es[j].Edge })
	}
	overallFailureRate, alloc := AdaptiveShares(coordinator.cfg.Nodes, observations, coordinator.cfg.Adapt)
	shares := map[string]float64{}
	for _, a := range alloc {
		shares[a.Node] = a.Share
	}
	coordinator.updates++
	coordinator.log(map[string]any{"rb": "alloc", "ts": formatTimestamp(t), "run": coordinator.cfg.RunID, "update": coordinator.updates,
		"window_start": formatTimestamp(cut), "p0": overallFailureRate, "nodes": alloc, "included": included})
	return coordinator.reallocate(shares, "adaptive", t)
}

type State struct {
	TS          string    `json:"ts"`
	Policy      string    `json:"policy"`
	Beta        float64   `json:"beta"`
	Capacity    float64   `json:"capacity"`
	Buckets     []*Bucket `json:"buckets"`
	SumRate     float64   `json:"sum_rate"`
	SumCap      float64   `json:"sum_cap"`
	SumTokens   float64   `json:"sum_tokens"`
	Initial     float64   `json:"initial"`
	SumRefill   float64   `json:"sum_refill"`
	SumOverflow float64   `json:"sum_overflow"`
	Granted     int64     `json:"granted"`
	Denied      int64     `json:"denied"`
	Updates     int       `json:"updates"`
}

func (coordinator *Coordinator) Snapshot() State {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	return coordinator.snapshot()
}

func (coordinator *Coordinator) snapshot() State {
	t := coordinator.now()
	s := State{TS: formatTimestamp(t), Policy: coordinator.cfg.Policy, Beta: coordinator.cfg.Beta, Capacity: coordinator.cfg.Capacity, Initial: coordinator.initial,
		Granted: coordinator.granted, Denied: coordinator.denied, Updates: coordinator.updates}
	for _, b := range coordinator.buckets {
		b.refill(t)
		s.SumRate += b.Rate
		s.SumCap += b.Cap
		s.SumTokens += b.Tokens
		s.SumRefill += b.Refill
		s.SumOverflow += b.Overflow
	}
	s.Buckets = coordinator.copyBuckets()
	return s
}

func (coordinator *Coordinator) LogSnapshot() {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	s := coordinator.snapshot()
	coordinator.log(map[string]any{"rb": "snapshot", "ts": s.TS, "run": coordinator.cfg.RunID, "policy": s.Policy, "beta": s.Beta,
		"capacity": s.Capacity, "buckets": s.Buckets, "sum_rate": s.SumRate, "sum_cap": s.SumCap,
		"sum_tokens": s.SumTokens, "initial": s.Initial, "sum_refill": s.SumRefill, "sum_overflow": s.SumOverflow,
		"granted": s.Granted, "denied": s.Denied, "updates": s.Updates})
}

func (coordinator *Coordinator) copyBuckets() []*Bucket {
	out := make([]*Bucket, len(coordinator.buckets))
	for i, b := range coordinator.buckets {
		cp := *b
		out[i] = &cp
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (coordinator *Coordinator) log(v map[string]any) {
	coordinator.seq++
	v["lseq"] = coordinator.seq
	_ = coordinator.ledger.Encode(v)
}

func formatTimestamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
