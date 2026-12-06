/*
 * Global Retry Budget Benchmark
 * File: scope_test.go
 * Description: Tests the workflow scopes and purposes that callers pass to
 * callees.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/grpc/metadata"
)

func TestEmptyScopeKeepsP1P2KeyFormat(t *testing.T) {
	if got := FaultKey(1, "p1c-0000", "", "cart.GetCart", 1, 1); got != "fault|1|p1c-0000|cart.GetCart|1|1" {
		t.Fatalf("empty scope changed the key: %q", got)
	}
	if got := FaultKey(1, "w", "step:review", "cart.GetCart", 1, 1); got != "fault|1|w|step:review|cart.GetCart|1|1" {
		t.Fatalf("scoped key %q", got)
	}
}

func TestDifferentScopesGiveDifferentKeys(t *testing.T) {
	a := FaultKey(1, "w", "step:review", "currency.GetSupportedCurrencies", 1, 1)
	b := FaultKey(1, "w", "step:order", "currency.GetSupportedCurrencies", 1, 1)
	c := FaultKey(1, "w", "", "currency.GetSupportedCurrencies", 1, 1)
	if a == b || a == c || b == c {
		t.Fatal("scopes must separate otherwise identical calls")
	}
}

func incomingCtx(metadataPairs ...string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs(metadataPairs...))
}

func TestIncomingScope(t *testing.T) {
	cases := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"unmodified caller", context.Background(), ""},
		{"workflow id only", incomingCtx(HeaderWorkflow, "w"), ""},
		{"root caller", incomingCtx(HeaderNode, "frontend", HeaderEdge, "checkout.PlaceOrder", HeaderCall, "1", HeaderAttempt, "1"),
			"frontend/checkout.PlaceOrder/1/1"},
		{"nested caller", incomingCtx(HeaderNode, "frontend", HeaderEdge, "recommendation.ListRecommendations", HeaderCall, "1", HeaderAttempt, "2", HeaderScope, "step:review"),
			"step:review>frontend/recommendation.ListRecommendations/1/2"},
	}
	for _, c := range cases {
		if got := IncomingScope(c.ctx); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestRetriedInvocationsGetDifferentScopes(t *testing.T) {
	first := IncomingScope(incomingCtx(HeaderNode, "frontend", HeaderEdge, "recommendation.ListRecommendations", HeaderCall, "1", HeaderAttempt, "1", HeaderScope, "step:review"))
	retry := IncomingScope(incomingCtx(HeaderNode, "frontend", HeaderEdge, "recommendation.ListRecommendations", HeaderCall, "1", HeaderAttempt, "2", HeaderScope, "step:review"))
	other := IncomingScope(incomingCtx(HeaderNode, "frontend", HeaderEdge, "recommendation.ListRecommendations", HeaderCall, "1", HeaderAttempt, "1", HeaderScope, "step:order"))
	if first == retry || first == other {
		t.Fatalf("scopes %q %q %q must differ", first, retry, other)
	}
	for _, s := range []string{first, retry, other} {
		if FaultKey(1, "w", s, "productcatalog.ListProducts", 1, 1) == FaultKey(1, "w", first, "productcatalog.ListProducts", 1, 1) && s != first {
			t.Fatal("re-executed subtree reuses fault keys")
		}
	}
}

func TestPurpose(t *testing.T) {
	if PurposeFrom(context.Background()) != PurposeCritical {
		t.Fatal("default purpose must be critical")
	}
	if PurposeFrom(WithPurpose(context.Background(), PurposeRecommendations)) != PurposeRecommendations {
		t.Fatal("purpose not stored")
	}
	if IncomingPurpose(incomingCtx(HeaderPurpose, PurposeRecommendations), PurposeCritical) != PurposeRecommendations {
		t.Fatal("incoming purpose not read")
	}
	if IncomingPurpose(context.Background(), PurposeCritical) != PurposeCritical {
		t.Fatal("fallback purpose not used")
	}
}

func TestScopeAndPurposeOnAttemptsBudgetAndRecords(t *testing.T) {
	configuration := testConfig(t, map[string]string{"RB_FAULT_RATES": "cart.GetCart=1", "RB_RETRY_MAX_ATTEMPTS": "2", "RB_BACKOFF_BASE_MS": "1", "RB_COORDINATOR_URL": "http://x"})
	var buffer bytes.Buffer
	b := &countingBudget{grant: true}
	interceptor := UnaryClientInterceptor(configuration, b, NewLogger(&buffer))
	testServer := &fakeServer{}
	ctx := WithPurpose(WithWorkflowScope(context.Background(), "w", "step:review"), PurposeRecommendations)

	_ = call(t, interceptor, ctx, "/hipstershop.CartService/GetCart", testServer)
	for i, md := range testServer.seen {
		if md.Get(HeaderScope)[0] != "step:review" || md.Get(HeaderPurpose)[0] != PurposeRecommendations {
			t.Fatalf("attempt %d metadata %v", i+1, md)
		}
	}
	if len(b.calls) != 1 || b.calls[0].Scope != "step:review" || b.calls[0].Purpose != PurposeRecommendations {
		t.Fatalf("budget request %+v", b.calls)
	}
	for _, r := range records(t, &buffer) {
		if r.Scope != "step:review" || r.Purpose != PurposeRecommendations {
			t.Fatalf("record %+v", r)
		}
	}

	want := InjectFault(configuration.Seed, "w", "step:review", "cart.GetCart", 1, 1, 1)
	if !want {
		t.Fatal("p = 1 must inject")
	}
}

func TestRootCallsSendNoScopeHeader(t *testing.T) {
	configuration := testConfig(t, nil)
	interceptor := UnaryClientInterceptor(configuration, &countingBudget{}, nil)
	testServer := &fakeServer{}
	_ = call(t, interceptor, WithWorkflow(context.Background(), "w"), "/hipstershop.CartService/GetCart", testServer)
	if len(testServer.seen[0].Get(HeaderScope)) != 0 {
		t.Fatal("root workflow must not send x-rb-scope")
	}
	if testServer.seen[0].Get(HeaderPurpose)[0] != PurposeCritical {
		t.Fatal("purpose header missing")
	}
}

func TestLoggerWriteServiceRecord(t *testing.T) {
	var buffer bytes.Buffer
	NewLogger(&buffer).Write(map[string]any{"rb": "quote", "ok": true})
	if got := buffer.String(); got != "{\"lseq\":1,\"ok\":true,\"rb\":\"quote\"}\n" {
		t.Fatalf("got %q", got)
	}
}
