/*
 * Global Retry Budget Benchmark
 * File: policies_test.go
 * Description: Tests the invariants of every strategy under random and
 * concurrent operations, and the adaptive allocation.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"bytes"
	"encoding/json"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

var policyNodes = []string{"frontend", "checkout", "shipping", "recommendation"}

var defaultAdapt = AdaptParams{Window: 6 * time.Second, Update: time.Second, Prior: 20, Epsilon: 0.01, MinShare: 0.05}

func p5Config(policy string, beta, capacity float64) Config {
	return Config{RunID: "r", Policy: policy, Beta: beta, Capacity: capacity, Nodes: policyNodes, InitialFull: true, Adapt: defaultAdapt}
}

func report(node string, sequenceNumber int, edges ...EdgeCounts) Report {
	return Report{Node: node, Run: "r", Seq: sequenceNumber, Edges: edges}
}

func ledgerRecords(t *testing.T, buffer *bytes.Buffer, kind string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("bad ledger line %q: %v", line, err)
		}
		if m["rb"] == kind {
			out = append(out, m)
		}
	}
	return out
}

func checkInvariants(t *testing.T, step string, s State, beta, capacity, elapsed float64) {
	t.Helper()
	if math.Abs(s.SumRate-beta) > 1e-9 || math.Abs(s.SumCap-capacity) > 1e-9 {
		t.Fatalf("%s: Σrate %v (β %v), Σcap %v (C %v)", step, s.SumRate, beta, s.SumCap, capacity)
	}
	for _, b := range s.Buckets {
		if b.Tokens < -1e-9 || b.Tokens > b.Cap+1e-9 {
			t.Fatalf("%s: bucket %+v out of [0, cap]", step, b)
		}
	}
	if want := s.Initial + s.SumRefill - s.SumOverflow - float64(s.Granted); math.Abs(s.SumTokens-want) > 1e-6 {
		t.Fatalf("%s: Σtokens %v, accounting says %v", step, s.SumTokens, want)
	}
	if limit := capacity + beta*elapsed; float64(s.Granted) > limit+1e-9 {
		t.Fatalf("%s: granted %d > C + β·T = %v", step, s.Granted, limit)
	}
	if math.Abs(s.SumRefill-beta*elapsed) > 1e-6 {
		t.Fatalf("%s: total refill %v, want β·T = %v", step, s.SumRefill, beta*elapsed)
	}
}

func TestPolicyInvariantsUnderRandomOperations(t *testing.T) {
	const beta, capacity = 10.0, 20.0
	for _, policy := range []string{PolicyEqual, PolicyFCFS, PolicyAdaptive} {
		clk := newClock()
		start := clk.Now()
		c := mustNew(t, p5Config(policy, beta, capacity), clk.Now)
		rng := rand.New(rand.NewSource(7))
		sequenceNumber := map[string]int{}
		for i := 0; i < 5000; i++ {
			switch op := rng.Intn(10); {
			case op < 5:
				c.Acquire(AcquireRequest{Node: policyNodes[rng.Intn(4)]})
			case op < 7:
				clk.Advance(time.Duration(rng.Intn(400)) * time.Millisecond)
			case op < 9:
				n := policyNodes[rng.Intn(4)]
				sequenceNumber[n]++
				a := rng.Intn(30)
				if err := c.Report(report(n, sequenceNumber[n], EdgeCounts{"e", a, rng.Intn(a + 1)})); err != nil {
					t.Fatal(err)
				}
			default:
				if err := c.Update(); (err == nil) != (policy == PolicyAdaptive) {
					t.Fatalf("%s: Update returned %v", policy, err)
				}
			}
			checkInvariants(t, policy, c.Snapshot(), beta, capacity, clk.Now().Sub(start).Seconds())
		}
		if s := c.Snapshot(); s.Granted == 0 || s.Denied == 0 {
			t.Fatalf("%s: the sequence should both grant and deny (%d, %d)", policy, s.Granted, s.Denied)
		}
	}
}

func TestConcurrentAdmissionIsAtomicForEveryPolicy(t *testing.T) {
	const capacity = 400.0
	for _, policy := range []string{PolicyEqual, PolicyFCFS, PolicyAdaptive} {
		clk := newClock()
		c := mustNew(t, p5Config(policy, 0, capacity), clk.Now)
		var wg sync.WaitGroup
		var mu sync.Mutex
		perNode := map[string]int{}
		for g := 0; g < 64; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				n := grants(c, policyNodes[g%4], 50)
				mu.Lock()
				perNode[policyNodes[g%4]] += n
				mu.Unlock()
			}(g)
		}
		if policy == PolicyAdaptive {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 1; i <= 200; i++ {
					_ = c.Report(report(policyNodes[i%4], i, EdgeCounts{"e", 10, i % 10}))
					if err := c.Update(); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		s := c.Snapshot()
		total := 0
		for _, n := range perNode {
			total += n
		}
		if int64(total) != s.Granted || s.Granted+s.Denied != 64*50 {
			t.Fatalf("%s: counted %d grants, state %d granted %d denied", policy, total, s.Granted, s.Denied)
		}
		if math.Abs(float64(s.Granted)+s.SumTokens-capacity) > 1e-6 {
			t.Fatalf("%s: granted %d + left %v != C %v", policy, s.Granted, s.SumTokens, capacity)
		}
		switch policy {
		case PolicyFCFS, PolicyEqual:
			if s.Granted != int64(capacity) {
				t.Fatalf("%s: granted %d, want %v", policy, s.Granted, capacity)
			}
		}
		if policy == PolicyEqual {
			for n, got := range perNode {
				if got != 100 {
					t.Fatalf("equal: node %s got %d, want exactly C/N = 100", n, got)
				}
			}
		}
	}
}

func TestGrantsNeverExceedCapacityPlusRefillForEveryPolicy(t *testing.T) {
	const beta, capacity = 2000.0, 50.0
	for _, policy := range []string{PolicyEqual, PolicyFCFS, PolicyAdaptive} {
		configuration := p5Config(policy, beta, capacity)
		c := mustNew(t, configuration, time.Now)
		start := time.Now()
		deadline := start.Add(200 * time.Millisecond)
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for time.Now().Before(deadline) {
					c.Acquire(AcquireRequest{Node: policyNodes[g%4]})
				}
			}(g)
		}
		if policy == PolicyAdaptive {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 1; time.Now().Before(deadline); i++ {
					_ = c.Report(report(policyNodes[i%4], i, EdgeCounts{"e", 20, (i * 7) % 21}))
					_ = c.Update()
					time.Sleep(time.Millisecond)
				}
			}()
		}
		wg.Wait()
		s := c.Snapshot()
		elapsed := time.Since(start).Seconds()
		if limit := capacity + beta*elapsed; float64(s.Granted) > limit {
			t.Fatalf("%s: granted %d > C + β·T = %.1f", policy, s.Granted, limit)
		}
		if math.Abs(s.SumRate-beta) > 1e-9 || math.Abs(s.SumCap-capacity) > 1e-9 {
			t.Fatalf("%s: Σrate %v Σcap %v", policy, s.SumRate, s.SumCap)
		}
	}
}

func TestEqualNeverBorrows(t *testing.T) {
	clk := newClock()
	c := mustNew(t, p5Config(PolicyEqual, 8, 20), clk.Now)
	if got := grants(c, "frontend", 50); got != 5 {
		t.Fatalf("frontend got %d, want its own C/N = 5", got)
	}

	clk.Advance(10 * time.Second)
	if got := grants(c, "frontend", 50); got != 5 {
		t.Fatalf("after 10 s frontend got %d, want its own capacity 5", got)
	}
	clk.Advance(time.Second)
	if got := grants(c, "frontend", 50); got != 2 {
		t.Fatalf("after 1 s frontend got %d, want its own refill 2", got)
	}
	if c.Reallocate(map[string]float64{"frontend": 0.7, "checkout": 0.1, "shipping": 0.1, "recommendation": 0.1}) == nil {
		t.Fatal("equal allocation must refuse reallocation")
	}
	if c.Update() == nil {
		t.Fatal("equal allocation must refuse adaptive updates")
	}
	_ = c.Report(report("frontend", 1, EdgeCounts{"e", 100, 100}))
	for _, b := range c.Snapshot().Buckets {
		if b.Rate != 2 || b.Cap != 5 {
			t.Fatalf("bucket %+v changed", b)
		}
	}
}

func TestFCFSHasNoPerNodeQuota(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyFCFS, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	if got := grants(c, "shipping", 100); got != 20 {
		t.Fatalf("one node got %d, want the whole capacity 20", got)
	}
	if grants(c, "checkout", 10) != 0 {
		t.Fatal("other nodes must find the shared bucket empty")
	}
	clk.Advance(time.Second)
	if got := grants(c, "recommendation", 100); got != 10 {
		t.Fatalf("one node got %d of the refill, want all 10", got)
	}
	for _, r := range ledgerRecords(t, &buffer, "acquire") {
		if r["bucket"] != "global" {
			t.Fatalf("FCFS used bucket %v", r["bucket"])
		}
	}
	if c.Reallocate(map[string]float64{"global": 1}) == nil || c.Update() == nil {
		t.Fatal("FCFS must refuse reallocation and updates")
	}
}

func TestAdaptiveSharesFormula(t *testing.T) {
	observations := map[string][]EdgeCounts{
		"frontend": {{"a", 60, 3}, {"b", 40, 2}},
		"checkout": {{"c", 100, 40}},
		"shipping": {{"d", 10, 5}},
	}
	overallFailureRate, got := AdaptiveShares(policyNodes, observations, defaultAdapt)
	if want := 50.0 / 210; math.Abs(overallFailureRate-want) > 1e-15 {
		t.Fatalf("p0 %v, want %v", overallFailureRate, want)
	}

	fhat := map[string]float64{
		"frontend":       (5 + 20*overallFailureRate) / (100 + 20),
		"checkout":       (40 + 20*overallFailureRate) / (100 + 20),
		"shipping":       (5 + 20*overallFailureRate) / (10 + 20),
		"recommendation": overallFailureRate,
	}
	totalWeight := 0.0
	for _, n := range policyNodes {
		totalWeight += 0.01 + fhat[n]
	}
	total := 0.0
	for _, a := range got {
		want := 0.05 + (1-4*0.05)*(0.01+fhat[a.Node])/totalWeight
		if math.Abs(a.Share-want) > 1e-12 || math.Abs(a.Smoothed-fhat[a.Node]) > 1e-12 {
			t.Fatalf("%s: share %v smoothed %v, want %v %v", a.Node, a.Share, a.Smoothed, want, fhat[a.Node])
		}
		if a.Share < 0.05 {
			t.Fatalf("%s: share %v below the minimum", a.Node, a.Share)
		}
		total += a.Share
	}
	if math.Abs(total-1) > 1e-12 {
		t.Fatalf("shares sum to %v", total)
	}
	if got[0].Attempts != 100 || got[0].Failures != 5 || *got[0].Raw != 0.05 || got[3].Raw != nil {
		t.Fatalf("counts %+v", got)
	}
}

func TestAdaptiveLowSamplesAndNoObservations(t *testing.T) {
	_, none := AdaptiveShares(policyNodes, nil, defaultAdapt)
	for _, a := range none {
		if a.Share != 0.25 {
			t.Fatalf("no observations: %s share %v, want 1/N", a.Node, a.Share)
		}
	}

	overallFailureRate, few := AdaptiveShares(policyNodes, map[string][]EdgeCounts{
		"frontend": {{"a", 1, 1}}, "checkout": {{"c", 400, 40}}, "shipping": {{"d", 400, 40}}, "recommendation": {{"e", 400, 40}},
	}, defaultAdapt)
	if few[0].Smoothed > 0.2 || few[0].Smoothed <= overallFailureRate {
		t.Fatalf("1/1 failures smoothed to %v (p0 %v)", few[0].Smoothed, overallFailureRate)
	}

	_, rate := AdaptiveShares(policyNodes, map[string][]EdgeCounts{
		"frontend": {{"a", 1000, 100}}, "shipping": {{"d", 50, 25}},
	}, defaultAdapt)
	if rate[2].Share <= rate[0].Share {
		t.Fatalf("shipping (50%% of 50) share %v <= frontend (10%% of 1000) share %v", rate[2].Share, rate[0].Share)
	}

	p := defaultAdapt
	p.MinShare = 0
	_, zero := AdaptiveShares(policyNodes, map[string][]EdgeCounts{"frontend": {{"a", 1000, 0}}, "checkout": {{"c", 1000, 1000}}}, p)
	if zero[0].Share <= 0 {
		t.Fatal("ε must keep every share positive")
	}
}

func shareOf(s State, node string) float64 {
	for _, b := range s.Buckets {
		if b.Name == node {
			return b.Rate / s.Beta
		}
	}
	return -1
}

func TestAdaptiveMovesInExpectedDirection(t *testing.T) {
	clk := newClock()
	c := mustNew(t, p5Config(PolicyAdaptive, 10, 20), clk.Now)
	if err := c.Update(); err != nil {
		t.Fatal(err)
	}
	for _, n := range policyNodes {
		if got := shareOf(c.Snapshot(), n); math.Abs(got-0.25) > 1e-12 {
			t.Fatalf("no reports: %s share %v, want 0.25", n, got)
		}
	}
	phase := func(sequenceNumber int, high string) {
		for i := 0; i < 6; i++ {
			clk.Advance(time.Second)
			for _, n := range policyNodes {
				f := 2
				if n == high {
					f = 16
				}
				if err := c.Report(report(n, sequenceNumber+i, EdgeCounts{"e", 40, f})); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Update(); err != nil {
				t.Fatal(err)
			}
		}
	}
	phase(1, "shipping")
	s := c.Snapshot()
	if !(shareOf(s, "shipping") > shareOf(s, "frontend") && shareOf(s, "shipping") > 0.4) {
		t.Fatalf("shipping fails most but shares are %+v", s.Buckets)
	}
	phase(7, "frontend")
	s = c.Snapshot()
	if !(shareOf(s, "frontend") > shareOf(s, "shipping") && shareOf(s, "frontend") > 0.4) {
		t.Fatalf("frontend now fails most but shares are %+v", s.Buckets)
	}
	if math.Abs(shareOf(s, "checkout")-shareOf(s, "recommendation")) > 1e-12 {
		t.Fatal("nodes with identical observations must get identical shares")
	}
}

func TestAdaptiveWindowBoundary(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyAdaptive, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	t0 := clk.Now()
	_ = c.ReportAt(report("shipping", 1, EdgeCounts{"e", 10, 10}), t0)
	_ = c.ReportAt(report("frontend", 1, EdgeCounts{"e", 10, 10}), t0.Add(time.Nanosecond))
	clk.Advance(6 * time.Second)
	if err := c.Update(); err != nil {
		t.Fatal(err)
	}
	alloc := ledgerRecords(t, &buffer, "alloc")[0]
	inc := alloc["included"].([]any)
	if len(inc) != 1 || inc[0].(map[string]any)["node"] != "frontend" {
		t.Fatalf("included %v, want only the frontend report", inc)
	}
	if len(ledgerRecords(t, &buffer, "report")) != 2 {
		t.Fatal("both reports must be logged")
	}
}

func TestAdaptiveUsesOnlyReports(t *testing.T) {
	base := map[string]string{"RB_POLICY": "adaptive", "RB_BETA": "10", "RB_CAPACITY": "20", "RB_NODES": strings.Join(policyNodes, ",")}
	withFaults := map[string]string{"RB_FAULT_RATES": "cart.GetCart=0.9", "RB_FAULT_RATES_2": "cart.GetCart=0.1", "RB_FAULT_SWITCH_AT": "3", "RB_SEED": "5"}
	for k, v := range base {
		withFaults[k] = v
	}
	a, err1 := configFromEnv(func(k string) string { return base[k] })
	b, err2 := configFromEnv(func(k string) string { return withFaults[k] })
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	if !bytes.Equal(ja, jb) {
		t.Fatalf("fault variables changed the coordinator config: %s vs %s", ja, jb)
	}
	run := func(configuration Config) []*Bucket {
		clk := newClock()
		c := mustNew(t, configuration, clk.Now)
		clk.Advance(time.Second)
		_ = c.Report(report("checkout", 1, EdgeCounts{"cart.GetCart", 30, 9}))
		_ = c.Update()
		return c.Snapshot().Buckets
	}
	ra, rb := run(a), run(b)
	for i := range ra {
		if ra[i].Rate != rb[i].Rate || ra[i].Tokens != rb[i].Tokens {
			t.Fatalf("allocation differs: %+v vs %+v", ra[i], rb[i])
		}
	}
}

func TestReallocationMovesOnlyExcessTokens(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyPartitioned, Beta: 0, Capacity: 40, Nodes: []string{"a", "b", "c", "d"}, InitialFull: true}, clk.Now)
	grants(c, "a", 8)
	equal := map[string]float64{"a": 0.25, "b": 0.25, "c": 0.25, "d": 0.25}
	if err := c.Reallocate(equal); err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"a": 2, "b": 10, "c": 10, "d": 10}
	for _, b := range c.Snapshot().Buckets {
		if b.Tokens != want[b.Name] {
			t.Fatalf("unchanged shares moved tokens: %+v", b)
		}
	}

	if err := c.Reallocate(map[string]float64{"a": 0.45, "b": 0.1, "c": 0.25, "d": 0.2}); err != nil {
		t.Fatal(err)
	}
	s := c.Snapshot()
	if math.Abs(s.SumTokens-32) > 1e-12 {
		t.Fatalf("tokens %v, want 32", s.SumTokens)
	}
	for _, b := range s.Buckets {
		if b.Name == "b" && b.Tokens != 4 {
			t.Fatalf("b %+v, want 4 tokens", b)
		}
		if b.Name == "c" && b.Tokens != 10 {
			t.Fatalf("c %+v must keep its tokens", b)
		}
	}
}

func TestReportValidationAndLogging(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyEqual, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	bad := []Report{
		report("intruder", 1, EdgeCounts{"e", 1, 0}),
		{Node: "checkout", Run: "other", Seq: 1},
		report("checkout", 1, EdgeCounts{"e", 1, 2}),
		report("checkout", 1, EdgeCounts{"e", -1, 0}),
	}
	for _, r := range bad {
		if c.Report(r) == nil {
			t.Errorf("report %+v accepted", r)
		}
	}
	if err := c.Report(report("checkout", 2, EdgeCounts{"e", 3, 1})); err != nil {
		t.Fatal(err)
	}
	recs := ledgerRecords(t, &buffer, "report")
	if len(recs) != 5 || recs[0]["accepted"] != false || recs[0]["error"] == nil || recs[4]["accepted"] != true {
		t.Fatalf("report records %v", recs)
	}
	if recs[4]["ts"] != formatTimestamp(clk.Now()) {
		t.Fatalf("report must be stamped with the receive time: %v", recs[4]["ts"])
	}

	testServer := httptest.NewServer(newHTTPHandler(c))
	defer testServer.Close()
	for body, want := range map[string]int{
		`{"node":"checkout","run":"r","seq":3,"edges":[{"edge":"e","attempts":2,"failures":0}]}`: 200,
		`{"node":"nobody","run":"r","seq":1}`:                                                    400,
		`not json`:                                                                               400,
	} {
		response, err := http.Post(testServer.URL+"/report", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != want {
			t.Errorf("%s: HTTP %d, want %d", body, response.StatusCode, want)
		}
	}
}

func TestAllocAndReallocRecords(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyAdaptive, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	_ = c.Report(report("shipping", 1, EdgeCounts{"productcatalog.GetProduct", 8, 4}, EdgeCounts{"cart.GetCart", 2, 0}))
	if err := c.Update(); err != nil {
		t.Fatal(err)
	}
	configuration := ledgerRecords(t, &buffer, "config")[0]
	if configuration["adapt"].(map[string]any)["window_ms"] != 6000.0 {
		t.Fatalf("config record lacks the adaptive parameters: %v", configuration)
	}
	alloc := ledgerRecords(t, &buffer, "alloc")[0]
	nodes := alloc["nodes"].([]any)
	ship := nodes[2].(map[string]any)
	if ship["node"] != "shipping" || ship["attempts"] != 10.0 || ship["failures"] != 4.0 || ship["raw"] != 0.4 || len(ship["edges"].([]any)) != 2 {
		t.Fatalf("alloc node record %v", ship)
	}
	if nodes[0].(map[string]any)["raw"] != nil || alloc["p0"] != 0.4 || alloc["update"] != 1.0 {
		t.Fatalf("alloc record %v", alloc)
	}
	re := ledgerRecords(t, &buffer, "realloc")[0]
	if re["reason"] != "adaptive" || math.Abs(re["total_tokens"].(float64)-re["total_after"].(float64)) > 1e-9 {
		t.Fatalf("realloc record %v", re)
	}
}

func TestOverflowAndServerTimingRecorded(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyFCFS, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(1500 * time.Millisecond)
	s := c.Snapshot()
	if s.SumRefill != 15 || s.SumOverflow != 15 || s.SumTokens != 20 {
		t.Fatalf("refill %v overflow %v tokens %v, want 15 15 20", s.SumRefill, s.SumOverflow, s.SumTokens)
	}
	c.AcquireAt(AcquireRequest{Node: "checkout"}, time.Now().Add(-3*time.Millisecond))
	record := ledgerRecords(t, &buffer, "acquire")[0]
	if us, ok := record["server_us"].(float64); !ok || us < 3000 {
		t.Fatalf("server_us %v", record["server_us"])
	}
	if b := c.Snapshot().Buckets[0]; b.Granted != 1 || b.Denied != 0 {
		t.Fatalf("per-bucket counts %+v", b)
	}
}

func TestConfigFromEnvP5(t *testing.T) {
	for _, p := range []string{"equal", "fcfs", "adaptive", "shared", "partitioned"} {
		env := map[string]string{"RB_POLICY": p, "RB_BETA": "10", "RB_CAPACITY": "20", "RB_NODES": strings.Join(policyNodes, ",")}
		configuration, err := configFromEnv(func(k string) string { return env[k] })
		if err != nil {
			t.Fatal(err)
		}
		if configuration.Adapt != defaultAdapt {
			t.Fatalf("defaults %+v, want the default values %+v", configuration.Adapt, defaultAdapt)
		}
		if _, err := New(configuration, newClock().Now, &bytes.Buffer{}); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
	for _, bad := range []map[string]string{{"RB_ADAPT_WINDOW_MS": "0"}, {"RB_ADAPT_PRIOR": "x"}, {"RB_ADAPT_UPDATE_MS": "-5"}} {
		env := map[string]string{"RB_POLICY": "adaptive", "RB_BETA": "10", "RB_CAPACITY": "20", "RB_NODES": "a"}
		for k, v := range bad {
			env[k] = v
		}
		if _, err := configFromEnv(func(k string) string { return env[k] }); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
	for _, p := range []AdaptParams{
		{Window: time.Second, Update: time.Second, Prior: 20, Epsilon: 0.01, MinShare: 0.3},
		{Window: time.Second, Update: time.Second, Prior: 0, Epsilon: 0.01},
		{Window: time.Second, Update: time.Second, Prior: 20, Epsilon: 0},
	} {
		configuration := p5Config(PolicyAdaptive, 10, 20)
		configuration.Adapt = p
		if _, err := New(configuration, newClock().Now, &bytes.Buffer{}); err == nil {
			t.Errorf("adaptive parameters %+v accepted", p)
		}
	}
	if _, err := New(Config{Policy: PolicyEqual, Beta: 1, Capacity: 1}, newClock().Now, &bytes.Buffer{}); err == nil {
		t.Error("equal without nodes accepted")
	}
}
