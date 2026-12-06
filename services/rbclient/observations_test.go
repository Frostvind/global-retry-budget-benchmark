/*
 * Global Retry Budget Benchmark
 * File: observations_test.go
 * Description: Tests the fault phases, the budget error kinds and the
 * observation reporter.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestWorkflowIndex(t *testing.T) {
	cases := map[string]int{"p5h-0123": 123, "p1a-0000": 0, "wf": -1, "a-b": -1, "x-": -1, "none": -1}
	for wf, want := range cases {
		if got := WorkflowIndex(wf); got != want {
			t.Errorf("WorkflowIndex(%q) = %d, want %d", wf, got, want)
		}
	}
}

func TestFaultPhaseSwitchByWorkflowNumber(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=0", "RB_FAULT_RATES_2": "cart.GetCart=1", "RB_FAULT_SWITCH_AT": "5"})
	if configuration.FaultRate("p5-0004", "cart.GetCart") != 0 || configuration.FaultRate("p5-0005", "cart.GetCart") != 1 || configuration.FaultRate("none", "cart.GetCart") != 0 {
		t.Fatal("wrong phase selection")
	}
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{}, nil)
	for i, wantFault := range map[int]bool{3: false, 4: false, 5: true, 9: true} {
		testServer := &fakeServer{}
		_ = call(t, interceptor, WithWorkflow(context.Background(), "p5-000"+string(rune('0'+i))), "/hipstershop.CartService/GetCart", testServer)
		if got := len(testServer.seen[0].Get(FaultHeader)) > 0; got != wantFault {
			t.Errorf("workflow %d: faulted=%v, want %v", i, got, wantFault)
		}
	}
}

func TestFaultPhaseConfigValidation(t *testing.T) {
	bad := []map[string]string{
		{"RB_FAULT_RATES_2": "cart.GetCart=1"},
		{"RB_FAULT_SWITCH_AT": "3"},
		{"RB_FAULT_RATES_2": "payment.Charge=1", "RB_FAULT_SWITCH_AT": "1"},
		{"RB_FAULT_RATES_2": "cart.GetCart=1", "RB_FAULT_SWITCH_AT": "-1"},
	}
	for _, env := range bad {
		if _, err := configFrom(func(k string) string { return env[k] }, "checkout", checkoutEdges); err == nil {
			t.Errorf("config %v accepted", env)
		}
	}
}

func TestBudgetErrorKinds(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = io.WriteString(w, `{"granted":true}`)
	}))
	defer slow.Close()
	fail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer fail.Close()
	garbage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "not json") }))
	defer garbage.Close()
	deny := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"granted":false,"bucket":"global","tokens_left":0.2}`)
	}))
	defer deny.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()

	cases := []struct {
		url, kind string
		granted   bool
	}{
		{slow.URL, ErrorTimeout, false}, {fail.URL, ErrorHTTP, false}, {garbage.URL, ErrorDecode, false},
		{closedURL, ErrorConnection, false}, {deny.URL, "", false},
	}
	for _, c := range cases {
		r := NewCoordinatorBudget(c.url, 50*time.Millisecond).Acquire(context.Background(), AcquireRequest{Node: "checkout"})
		if r.ErrorKind != c.kind || r.Granted != c.granted || (c.kind == "") != (r.Error == "") {
			t.Errorf("%s: %+v, want kind %q", c.url, r, c.kind)
		}
	}
}

func TestBudgetErrorKindInAttemptRecord(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "3", "RB_COORDINATOR_URL": "http://x"})
	var buffer bytes.Buffer
	b := budgetFunc(func(AcquireRequest) AcquireResult { return AcquireResult{Error: "deadline", ErrorKind: ErrorTimeout} })
	_ = call(t, UnaryClientInterceptor(configuration, b, NewLogger(&buffer)), WithWorkflow(context.Background(), "w"), "/hipstershop.CartService/GetCart", &fakeServer{})
	r := records(t, &buffer)[0]
	if r.Decision != DecisionBudgetError || r.BudgetErrorKind != ErrorTimeout {
		t.Fatalf("record %+v", r)
	}
}

type budgetFunc func(AcquireRequest) AcquireResult

func (f budgetFunc) Acquire(_ context.Context, r AcquireRequest) AcquireResult { return f(r) }

func TestReporterCountsFirstAttemptsOnly(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "3", "RB_BACKOFF_BASE_MS": "1", "RB_COORDINATOR_URL": "http://x"})
	rep := NewReporter(configuration, nil)
	interceptor := UnaryClientInterceptorWith(configuration, &countingBudget{grant: true}, nil, rep)
	ctx := WithWorkflow(context.Background(), "w")
	_ = call(t, interceptor, ctx, "/hipstershop.CartService/GetCart", &fakeServer{})
	_ = call(t, interceptor, ctx, "/hipstershop.CurrencyService/Convert", &fakeServer{})
	_ = call(t, interceptor, ctx, "/hipstershop.CurrencyService/Convert", &fakeServer{})
	_ = call(t, interceptor, ctx, "/hipstershop.PaymentService/Charge", &fakeServer{})
	failing := &fakeServer{next: func(metadata.MD) error { return status.Error(codes.Internal, "x") }}
	_ = call(t, interceptor, ctx, "/hipstershop.ShippingService/GetQuote", failing)
	_, got := rep.take()
	want := []EdgeCounts{{"cart.GetCart", 1, 1}, {"currency.Convert", 2, 0}, {"shipping.GetQuote", 1, 1}}
	if len(got) != len(want) {
		t.Fatalf("counts %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("counts %+v, want %+v", got, want)
		}
	}
	if _, again := rep.take(); again != nil {
		t.Fatal("counts must reset after a report")
	}
}

func TestReporterSendsAndLogsReports(t *testing.T) {
	var mu sync.Mutex
	var got []Report
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rep Report
		_ = json.NewDecoder(r.Body).Decode(&rep)
		mu.Lock()
		got = append(got, rep)
		mu.Unlock()
		if r.URL.Path != "/report" {
			w.WriteHeader(404)
		}
	}))
	defer ok.Close()
	var buffer bytes.Buffer
	configuration := testConfig(t, map[string]string{"RB_COORDINATOR_URL": ok.URL, "RB_RUN_ID": "r"})
	rep := NewReporter(configuration, NewLogger(&buffer))
	rep.Flush()
	rep.Observe("cart.GetCart", true)
	rep.Observe("cart.GetCart", false)
	rep.Flush()
	if len(got) != 1 || got[0].Node != "checkout" || got[0].Seq != 1 || got[0].Edges[0] != (EdgeCounts{"cart.GetCart", 2, 1}) {
		t.Fatalf("reports %+v", got)
	}

	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	down.Close()
	configuration.CoordinatorURL = down.URL
	lost := NewReporter(configuration, NewLogger(&buffer))
	lost.Observe("cart.GetCart", false)
	lost.Flush()
	if _, again := lost.take(); again != nil {
		t.Fatal("a lost report must not be resent")
	}
	var recs []ReportRecord
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var r ReportRecord
		_ = json.Unmarshal([]byte(line), &r)
		recs = append(recs, r)
	}
	if len(recs) != 2 || !recs[0].OK || recs[1].OK || recs[1].Error == "" || recs[0].RB != "report_sent" {
		t.Fatalf("report records %+v", recs)
	}
}

func TestNodeInterceptorStartsReporterOnlyWithCoordinator(t *testing.T) {
	local := testConfig(t, map[string]string{"RB_BUDGET_MODE": "unlimited-local"})
	if NodeInterceptor(local, UnlimitedLocal{}, nil) == nil {
		t.Fatal("nil interceptor")
	}
	off := testConfig(t, map[string]string{"RB_REPORT_MS": "0"})
	if off.ReportInterval != 0 {
		t.Fatal("RB_REPORT_MS=0 must switch reporting off")
	}
	def := testConfig(t, nil)
	if def.ReportInterval != time.Second || def.ReportTimeout != time.Second {
		t.Fatalf("defaults %v %v", def.ReportInterval, def.ReportTimeout)
	}
}
