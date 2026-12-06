/*
 * Global Retry Budget Benchmark
 * File: coordinator_test.go
 * Description: Tests the coordinator's buckets, admission, reallocation and
 * HTTP interface.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *fakeClock { return &fakeClock{t: time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)} }
func (clock *fakeClock) Now() time.Time {
	clock.mu.Lock()
	defer clock.mu.Unlock()
	return clock.t
}
func (clock *fakeClock) Advance(d time.Duration) {
	clock.mu.Lock()
	clock.t = clock.t.Add(d)
	clock.mu.Unlock()
}

func mustNew(t *testing.T, configuration Config, now func() time.Time) *Coordinator {
	t.Helper()
	c, err := New(configuration, now, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func grants(c *Coordinator, node string, n int) int {
	got := 0
	for i := 0; i < n; i++ {
		if c.Acquire(AcquireRequest{Node: node}).Granted {
			got++
		}
	}
	return got
}

func TestZeroBudgetNeverGrants(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 0, Capacity: 0, InitialFull: true}, clk.Now)
	for i := 0; i < 100; i++ {
		clk.Advance(time.Second)
		if c.Acquire(AcquireRequest{Node: "checkout"}).Granted {
			t.Fatal("zero budget granted a token")
		}
	}
}

func TestFullBucketGrantsExactlyCapacity(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 5, Capacity: 10, InitialFull: true}, clk.Now)
	if got := grants(c, "checkout", 50); got != 10 {
		t.Fatalf("granted %d with frozen clock, want exactly 10", got)
	}
}

func TestEmptyStart(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 5, Capacity: 10, InitialFull: false}, clk.Now)
	if got := grants(c, "checkout", 5); got != 0 {
		t.Fatalf("empty bucket granted %d", got)
	}
}

func TestRefillRateAndCap(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 4, Capacity: 10, InitialFull: false}, clk.Now)
	clk.Advance(500 * time.Millisecond)
	if got := grants(c, "x", 10); got != 2 {
		t.Fatalf("after 0.5 s at 4/s: granted %d, want 2", got)
	}
	clk.Advance(time.Hour)
	if got := grants(c, "x", 100); got != 10 {
		t.Fatalf("after a long idle period: granted %d, want capacity 10", got)
	}
}

func TestConcurrentAdmissionIsAtomic(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 1000, Capacity: 500, InitialFull: true}, clk.Now)
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := grants(c, "checkout", 100)
			mu.Lock()
			total += n
			mu.Unlock()
		}()
	}
	wg.Wait()
	s := c.Snapshot()
	if total != 500 || s.Granted != 500 || s.Denied != 64*100-500 || s.SumTokens != 0 {
		t.Fatalf("granted %d (state %d), denied %d, tokens left %v", total, s.Granted, s.Denied, s.SumTokens)
	}
}

func TestGrantsNeverExceedCapacityPlusRefill(t *testing.T) {
	const beta, capacity = 2000.0, 50.0
	c := mustNew(t, Config{Policy: PolicyShared, Beta: beta, Capacity: capacity, InitialFull: true}, time.Now)
	start := time.Now()
	deadline := start.Add(200 * time.Millisecond)
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				c.Acquire(AcquireRequest{Node: "n"})
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	s := c.Snapshot()
	if limit := capacity + beta*elapsed; float64(s.Granted) > limit {
		t.Fatalf("granted %d > C + β·T = %.1f", s.Granted, limit)
	}
	if s.Granted < int64(capacity) {
		t.Fatalf("granted only %d; the initial %v tokens should all be used", s.Granted, capacity)
	}
}

func TestPartitionedEqualSharesAndIsolation(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyPartitioned, Beta: 8, Capacity: 20, Nodes: []string{"a", "b", "c", "d"}, InitialFull: true}, clk.Now)
	s := c.Snapshot()
	if s.SumRate != 8 || s.SumCap != 20 || len(s.Buckets) != 4 {
		t.Fatalf("sums %v %v buckets %d", s.SumRate, s.SumCap, len(s.Buckets))
	}
	for _, b := range s.Buckets {
		if b.Rate != 2 || b.Cap != 5 || b.Tokens != 5 {
			t.Fatalf("bucket %+v, want rate 2, cap 5, tokens 5", b)
		}
	}
	if got := grants(c, "a", 20); got != 5 {
		t.Fatalf("node a granted %d, want its own 5", got)
	}
	if got := grants(c, "b", 20); got != 5 {
		t.Fatalf("node b granted %d; a's use must not affect b", got)
	}
}

func TestUnknownNodeIsDenied(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyPartitioned, Beta: 1, Capacity: 10, Nodes: []string{"a"}, InitialFull: true}, clk.Now)
	r := c.Acquire(AcquireRequest{Node: "intruder"})
	if r.Granted || r.Error == "" {
		t.Fatalf("unknown node: %+v", r)
	}
	shared := mustNew(t, Config{Policy: PolicyShared, Beta: 1, Capacity: 10, Nodes: []string{"checkout"}, InitialFull: true}, clk.Now)
	if shared.Acquire(AcquireRequest{Node: "frontend"}).Granted {
		t.Fatal("shared policy with a node list must deny unlisted nodes")
	}
}

func TestReallocateConservesTokens(t *testing.T) {
	const beta, capacity = 12.0, 30.0
	nodes := []string{"frontend", "checkout", "recommendation", "shipping"}
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyPartitioned, Beta: beta, Capacity: capacity, Nodes: nodes, InitialFull: true}, clk.Now)
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 2000; i++ {
		clk.Advance(time.Duration(rng.Intn(500)) * time.Millisecond)
		grants(c, nodes[rng.Intn(len(nodes))], rng.Intn(4))

		before := c.Snapshot().SumTokens
		shares, sum := map[string]float64{}, 0.0
		for _, n := range nodes {
			shares[n] = rng.Float64() + 0.01
			sum += shares[n]
		}
		for n := range shares {
			shares[n] /= sum
		}
		if err := c.Reallocate(shares); err != nil {
			t.Fatal(err)
		}
		s := c.Snapshot()
		if math.Abs(s.SumTokens-before) > 1e-9 {
			t.Fatalf("step %d: tokens %v -> %v", i, before, s.SumTokens)
		}
		if math.Abs(s.SumRate-beta) > 1e-9 || math.Abs(s.SumCap-capacity) > 1e-9 {
			t.Fatalf("step %d: Σrate %v Σcap %v", i, s.SumRate, s.SumCap)
		}
		for _, b := range s.Buckets {
			if b.Tokens < -1e-12 || b.Tokens > b.Cap+1e-9 {
				t.Fatalf("step %d: bucket %+v out of range", i, b)
			}
			if math.Abs(b.Rate-shares[b.Name]*beta) > 1e-9 {
				t.Fatalf("step %d: bucket %s rate %v, want %v", i, b.Name, b.Rate, shares[b.Name]*beta)
			}
		}
	}
}

func TestReallocateRejectsInvalidShares(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyPartitioned, Beta: 1, Capacity: 4, Nodes: []string{"a", "b"}, InitialFull: true}, clk.Now)
	bad := []map[string]float64{
		{"a": 0.5, "b": 0.6},
		{"a": 1.5, "b": -0.5},
		{"a": 1},
		{"a": 0.5, "b": 0.25, "c": 0.25},
		{"a": 0.5, "x": 0.5},
	}
	for _, s := range bad {
		if err := c.Reallocate(s); err == nil {
			t.Errorf("shares %v accepted", s)
		}
	}
	shared := mustNew(t, Config{Policy: PolicyShared, Beta: 1, Capacity: 4, InitialFull: true}, clk.Now)
	if shared.Reallocate(map[string]float64{"x": 1}) == nil {
		t.Error("reallocation must be refused for the shared policy")
	}
}

func TestLedgerRecordsEveryAcquire(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(Config{RunID: "r", Policy: PolicyShared, Beta: 0, Capacity: 2, InitialFull: true}, clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	grants(c, "checkout", 3)
	var acquires []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatal(err)
		}
		if m["rb"] == "acquire" {
			acquires = append(acquires, m)
		}
	}
	if len(acquires) != 3 {
		t.Fatalf("%d acquire records, want 3", len(acquires))
	}
	wantGranted := []bool{true, true, false}
	for i, a := range acquires {
		before, after := a["tokens_before"].(float64), a["tokens_after"].(float64)
		if a["granted"] != wantGranted[i] {
			t.Fatalf("record %d granted=%v", i, a["granted"])
		}
		if wantGranted[i] && before-after != 1 || !wantGranted[i] && before != after {
			t.Fatalf("record %d: before %v after %v", i, before, after)
		}
	}
}

func TestHTTPAPI(t *testing.T) {
	clk := newClock()
	c := mustNew(t, Config{Policy: PolicyShared, Beta: 0, Capacity: 1, InitialFull: true}, clk.Now)
	testServer := httptest.NewServer(newHTTPHandler(c))
	defer testServer.Close()

	post := func(body string) (int, AcquireResult) {
		response, err := http.Post(testServer.URL+"/acquire", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		var r AcquireResult
		_ = json.NewDecoder(response.Body).Decode(&r)
		return response.StatusCode, r
	}
	if code, r := post(`{"node":"checkout","edge":"cart.GetCart","workflow":"w","call":1,"attempt":2}`); code != 200 || !r.Granted {
		t.Fatalf("first acquire: %d %+v", code, r)
	}
	if code, r := post(`{"node":"checkout","attempt":2}`); code != 200 || r.Granted {
		t.Fatalf("second acquire must be denied: %d %+v", code, r)
	}
	if code, _ := post(`not json`); code != http.StatusBadRequest {
		t.Fatalf("bad JSON gave %d", code)
	}
	response, err := http.Get(testServer.URL + "/acquire")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /acquire gave %d", response.StatusCode)
	}
	response, err = http.Get(testServer.URL + "/state")
	if err != nil {
		t.Fatal(err)
	}
	var s State
	_ = json.NewDecoder(response.Body).Decode(&s)
	response.Body.Close()
	if s.Granted != 1 || s.Denied != 1 {
		t.Fatalf("state %+v", s)
	}
}

func TestConfigFromEnv(t *testing.T) {
	env := map[string]string{"RB_POLICY": "partitioned", "RB_BETA": "4", "RB_CAPACITY": "8", "RB_NODES": "a, b"}
	configuration, err := configFromEnv(func(k string) string { return env[k] })
	if err != nil || configuration.Beta != 4 || configuration.Capacity != 8 || len(configuration.Nodes) != 2 || !configuration.InitialFull {
		t.Fatalf("%+v %v", configuration, err)
	}
	if _, err := configFromEnv(func(string) string { return "" }); err == nil {
		t.Fatal("missing RB_BETA must be an error")
	}
}

func TestLedgerRecordsScopeAndPurpose(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(Config{RunID: "r", Policy: PolicyShared, Beta: 0, Capacity: 1, InitialFull: true}, clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	c.Acquire(AcquireRequest{Node: "recommendation", Edge: "productcatalog.ListProducts", Workflow: "w",
		Scope: "step:review>frontend/recommendation.ListRecommendations/1/1", Purpose: "recommendations", Call: 1, Attempt: 2})
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var m map[string]any
		_ = json.Unmarshal([]byte(line), &m)
		if m["rb"] == "acquire" {
			found = m["scope"] == "step:review>frontend/recommendation.ListRecommendations/1/1" && m["purpose"] == "recommendations" && m["granted"] == true
		}
	}
	if !found {
		t.Fatalf("ledger lacks scope/purpose: %s", buffer.String())
	}
}
