/*
 * Global Retry Budget Benchmark
 * File: interceptor_test.go
 * Description: Tests the interceptor's retries, budget requests and attempt
 * records.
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
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var checkoutEdges = []string{"cart.GetCart", "productcatalog.GetProduct", "currency.Convert", "shipping.GetQuote"}

func testConfig(t *testing.T, env map[string]string) Config {
	t.Helper()
	configuration, err := configFrom(func(k string) string { return env[k] }, "checkout", checkoutEdges)
	if err != nil {
		t.Fatal(err)
	}
	return configuration
}

type fakeServer struct {
	mu   sync.Mutex
	seen []metadata.MD
	next func(md metadata.MD) error
}

func (server *fakeServer) invoker(ctx context.Context, method string, request, reply any, clientConnection *grpc.ClientConn, callOptions ...grpc.CallOption) error {
	md, _ := metadata.FromOutgoingContext(ctx)
	server.mu.Lock()
	server.seen = append(server.seen, md.Copy())
	server.mu.Unlock()
	if len(md.Get(FaultHeader)) > 0 {
		return status.Error(codes.Unavailable, "fault filter abort")
	}
	if server.next != nil {
		return server.next(md)
	}
	return nil
}

type countingBudget struct {
	mu    sync.Mutex
	grant bool
	err   string
	calls []AcquireRequest
}

func (budget *countingBudget) Acquire(_ context.Context, r AcquireRequest) AcquireResult {
	budget.mu.Lock()
	defer budget.mu.Unlock()
	budget.calls = append(budget.calls, r)
	return AcquireResult{Granted: budget.grant, Bucket: "global", Error: budget.err}
}

func records(t *testing.T, buffer *bytes.Buffer) []AttemptRecord {
	t.Helper()
	var out []AttemptRecord
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		if line == "" {
			continue
		}
		var r AttemptRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func call(t *testing.T, interceptor grpc.UnaryClientInterceptor, ctx context.Context, method string, testServer *fakeServer) error {
	t.Helper()
	return interceptor(ctx, method, nil, nil, nil, testServer.invoker)
}

func TestMetadataOnEveryAttempt(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_RUN_ID": "r1"})
	var buffer bytes.Buffer
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{}, NewLogger(&buffer))
	testServer := &fakeServer{}
	ctx := WithWorkflow(context.Background(), "wf-1")

	_ = call(t, interceptor, ctx, "/hipstershop.CurrencyService/Convert", testServer)
	_ = call(t, interceptor, ctx, "/hipstershop.CurrencyService/Convert", testServer)
	_ = call(t, interceptor, ctx, "/hipstershop.PaymentService/Charge", testServer)

	want := []map[string]string{
		{HeaderWorkflow: "wf-1", HeaderNode: "checkout", HeaderEdge: "currency.Convert", HeaderCall: "1", HeaderAttempt: "1"},
		{HeaderWorkflow: "wf-1", HeaderNode: "checkout", HeaderEdge: "currency.Convert", HeaderCall: "2", HeaderAttempt: "1"},
		{HeaderWorkflow: "wf-1", HeaderNode: "checkout", HeaderEdge: "payment.Charge", HeaderCall: "1", HeaderAttempt: "1"},
	}
	for i, w := range want {
		for k, v := range w {
			if got := testServer.seen[i].Get(k); len(got) != 1 || got[0] != v {
				t.Errorf("call %d: %s = %v, want %q", i, k, got, v)
			}
		}
		if len(testServer.seen[i].Get(FaultHeader)) != 0 {
			t.Errorf("call %d: unexpected fault header", i)
		}
	}
	if n := len(records(t, &buffer)); n != 3 {
		t.Fatalf("got %d attempt records, want 3", n)
	}
}

func TestFaultRateOnlyAllowedOnRetryEdges(t *testing.T) {
	for _, bad := range []string{"payment.Charge=1", "shipping.ShipOrder=0.5", "cart.EmptyCart=1", "email.SendOrderConfirmation=1"} {
		_, err := configFrom(func(k string) string {
			return map[string]string{"RB_FAULT_RATES": bad}[k]
		}, "checkout", checkoutEdges)
		if err == nil {
			t.Errorf("RB_FAULT_RATES=%s was accepted; it must be rejected", bad)
		}
	}
}

func TestFullFaultNoRetries(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "1"})
	var buffer bytes.Buffer
	b := &countingBudget{grant: true}
	interceptor := UnaryClientInterceptor(configuration, b, NewLogger(&buffer))
	testServer := &fakeServer{}

	err := call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.CartService/GetCart", testServer)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("want UNAVAILABLE, got %v", err)
	}
	if len(testServer.seen) != 1 || len(b.calls) != 0 {
		t.Fatalf("attempts=%d budget calls=%d, want 1 and 0", len(testServer.seen), len(b.calls))
	}
	r := records(t, &buffer)[0]
	if !r.FaultInjected || r.Decision != DecisionMaxAttempts {
		t.Fatalf("record %+v", r)
	}
}

func TestNoWorkflowMeansNoFault(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1"})
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{}, nil)
	testServer := &fakeServer{}
	if err := call(t, interceptor, context.Background(), "/hipstershop.CartService/GetCart", testServer); err != nil {
		t.Fatalf("call without workflow must not be faulted: %v", err)
	}
}

func TestRetryGrantedUntilMaxAttempts(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "3", "RB_BACKOFF_BASE_MS": "1", "RB_COORDINATOR_URL": "http://x"})
	var buffer bytes.Buffer
	b := &countingBudget{grant: true}
	interceptor := UnaryClientInterceptor(configuration, b, NewLogger(&buffer))
	testServer := &fakeServer{}

	_ = call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.CartService/GetCart", testServer)
	if len(testServer.seen) != 3 {
		t.Fatalf("attempts = %d, want 3", len(testServer.seen))
	}
	if len(b.calls) != 2 || b.calls[0].Attempt != 2 || b.calls[1].Attempt != 3 || b.calls[0].Call != 1 || b.calls[1].Call != 1 {
		t.Fatalf("budget calls %+v, want attempts 2 and 3", b.calls)
	}
	recs := records(t, &buffer)
	got := []string{recs[0].Decision, recs[1].Decision, recs[2].Decision}
	if strings.Join(got, ",") != "granted,granted,max_attempts" {
		t.Fatalf("decisions %v", got)
	}
	for i, md := range testServer.seen {
		if md.Get(HeaderCall)[0] != "1" || md.Get(HeaderAttempt)[0] != []string{"1", "2", "3"}[i] {
			t.Fatalf("attempt %d metadata %v", i+1, md)
		}
	}
}

func TestDeniedRetryStops(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "3", "RB_COORDINATOR_URL": "http://x"})
	var buffer bytes.Buffer
	b := &countingBudget{grant: false}
	interceptor := UnaryClientInterceptor(configuration, b, NewLogger(&buffer))
	testServer := &fakeServer{}
	_ = call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.CartService/GetCart", testServer)
	if len(testServer.seen) != 1 || len(b.calls) != 1 || records(t, &buffer)[0].Decision != DecisionDenied {
		t.Fatalf("attempts=%d budget=%d", len(testServer.seen), len(b.calls))
	}
}

func TestBudgetErrorFailsClosed(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "3", "RB_COORDINATOR_URL": "http://x"})
	var buffer bytes.Buffer
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{grant: true, err: "timeout"}, NewLogger(&buffer))
	testServer := &fakeServer{}
	_ = call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.CartService/GetCart", testServer)
	if len(testServer.seen) != 1 || records(t, &buffer)[0].Decision != DecisionBudgetError {
		t.Fatal("a budget error must deny the retry")
	}
}

func TestOnlyUnavailableIsRetried(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_RETRY_MAX_ATTEMPTS": "3", "RB_COORDINATOR_URL": "http://x"})
	b := &countingBudget{grant: true}
	interceptor := UnaryClientInterceptor(configuration, b, nil)
	for _, c := range []codes.Code{codes.Internal, codes.DeadlineExceeded, codes.Unknown, codes.FailedPrecondition} {
		testServer := &fakeServer{next: func(metadata.MD) error { return status.Error(c, "x") }}
		_ = call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.CartService/GetCart", testServer)
		if len(testServer.seen) != 1 {
			t.Errorf("%v was retried", c)
		}
	}
	if len(b.calls) != 0 {
		t.Fatal("budget must not be asked for non-retryable codes")
	}
}

func TestNonEligibleEdgesNeverRetried(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_RETRY_MAX_ATTEMPTS": "5", "RB_COORDINATOR_URL": "http://x"})
	b := &countingBudget{grant: true}
	interceptor := UnaryClientInterceptor(configuration, b, nil)
	for _, m := range []string{"/hipstershop.PaymentService/Charge", "/hipstershop.ShippingService/ShipOrder", "/hipstershop.CartService/EmptyCart", "/hipstershop.EmailService/SendOrderConfirmation"} {
		testServer := &fakeServer{next: func(metadata.MD) error { return status.Error(codes.Unavailable, "down") }}
		_ = call(t, interceptor, WithWorkflow(context.Background(), "wf"), m, testServer)
		if len(testServer.seen) != 1 || len(testServer.seen[0].Get(FaultHeader)) != 0 {
			t.Errorf("%s: attempts=%d, must be exactly 1 and never faulted", m, len(testServer.seen))
		}
	}
	if len(b.calls) != 0 {
		t.Fatal("budget must never be asked for non-eligible edges")
	}
}

func TestOrganicUnavailableIsRetriedWithoutFaultHeader(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_RETRY_MAX_ATTEMPTS": "2", "RB_BACKOFF_BASE_MS": "1", "RB_COORDINATOR_URL": "http://x"})
	n := 0
	testServer := &fakeServer{next: func(metadata.MD) error {
		n++
		if n == 1 {
			return status.Error(codes.Unavailable, "overloaded")
		}
		return nil
	}}
	var buffer bytes.Buffer
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{grant: true}, NewLogger(&buffer))
	if err := call(t, interceptor, WithWorkflow(context.Background(), "wf"), "/hipstershop.ShippingService/GetQuote", testServer); err != nil {
		t.Fatal(err)
	}
	recs := records(t, &buffer)
	if len(recs) != 2 || recs[0].FaultInjected || recs[1].Code != "OK" {
		t.Fatalf("records %+v", recs)
	}
}

func TestBackoffSchedule(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_BACKOFF_BASE_MS": "10", "RB_BACKOFF_MULTIPLIER": "2", "RB_BACKOFF_MAX_MS": "30"})
	want := map[int]time.Duration{2: 10 * time.Millisecond, 3: 20 * time.Millisecond, 4: 30 * time.Millisecond, 5: 30 * time.Millisecond}
	for attempt, w := range want {
		if got := configuration.Backoff("wf", "", "e", 1, attempt); got != w {
			t.Errorf("attempt %d: %v, want %v", attempt, got, w)
		}
	}
	jit := testConfig(t, map[string]string{"RB_BACKOFF_BASE_MS": "100", "RB_BACKOFF_JITTER": "0.5", "RB_SEED": "3"})
	a, b := jit.Backoff("wf", "", "e", 1, 2), jit.Backoff("wf", "", "e", 1, 2)
	if a != b || a < 50*time.Millisecond || a > 100*time.Millisecond {
		t.Fatalf("jittered backoff %v %v must be deterministic and within [50ms, 100ms]", a, b)
	}
}

func TestEdgeFromMethod(t *testing.T) {
	cases := map[string]string{
		"/hipstershop.CartService/GetCart":                "cart.GetCart",
		"/hipstershop.ProductCatalogService/GetProduct":   "productcatalog.GetProduct",
		"/hipstershop.ShippingService/GetQuote":           "shipping.GetQuote",
		"/hipstershop.EmailService/SendOrderConfirmation": "email.SendOrderConfirmation",
	}
	for in, want := range cases {
		if got := EdgeFromMethod(in); got != want {
			t.Errorf("%s -> %s, want %s", in, got, want)
		}
	}
}

func TestIncomingWorkflowID(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(HeaderWorkflow, "from-header"))
	if got := IncomingWorkflowID(ctx, "fallback"); got != "from-header" {
		t.Fatal(got)
	}
	if got := IncomingWorkflowID(context.Background(), "fallback"); got != "fallback" {
		t.Fatal(got)
	}
}
