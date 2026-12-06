/*
 * Global Retry Budget Benchmark
 * File: m1_test.go
 * Description: Tests shipping's catalog lookups and quote values.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"golang.org/x/net/context"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/shippingservice/genproto"
	"rb.local/rbclient"
)

type fakeCatalog struct {
	prices   map[string]int64
	failAt   int
	failWith codes.Code
	calls    []string
}

func (f *fakeCatalog) GetProduct(ctx context.Context, in *pb.GetProductRequest, callOptions ...grpc.CallOption) (*pb.Product, error) {
	f.calls = append(f.calls, in.GetId())
	if len(f.calls) == f.failAt {
		return nil, status.Error(f.failWith, "catalog down")
	}
	n := f.prices[in.GetId()]
	return &pb.Product{Id: in.GetId(), PriceUsd: &pb.Money{CurrencyCode: "USD", Units: n / nanosPerDollar, Nanos: int32(n % nanosPerDollar)}}, nil
}

func (f *fakeCatalog) ListProducts(context.Context, *pb.Empty, ...grpc.CallOption) (*pb.ListProductsResponse, error) {
	panic("not used")
}

func (f *fakeCatalog) SearchProducts(context.Context, *pb.SearchProductsRequest, ...grpc.CallOption) (*pb.SearchProductsResponse, error) {
	panic("not used")
}

func TestQuoteFromLines(t *testing.T) {
	cases := []struct {
		lines []quoteLine
		want  Quote
	}{
		{nil, Quote{8, 99}},
		{[]quoteLine{{"0PUK6V6EV0", 1, 18_990_000_000}}, Quote{9, 37}},
		{[]quoteLine{{"a", 1, 750_000_000}}, Quote{9, 1}},
		{[]quoteLine{{"a", 1, 18_990_000_000}, {"b", 2, 109_990_000_000}}, Quote{13, 77}},
		{[]quoteLine{{"a", 10, 109_990_000_000}, {"b", 10, 89_990_000_000}}, Quote{48, 99}},
	}
	for _, c := range cases {
		if got := QuoteFromLines(c.lines); got != c.want {
			t.Errorf("QuoteFromLines(%v) = %v, want %v", c.lines, got, c.want)
		}
	}
}

func withLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buffer bytes.Buffer
	old := rbLog
	rbLog = rbclient.NewLogger(&buffer)
	t.Cleanup(func() { rbLog = old })
	return &buffer
}

func quoteRecords(t *testing.T, buffer *bytes.Buffer) []quoteRecord {
	t.Helper()
	var out []quoteRecord
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var r quoteRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func items(ids ...string) []*pb.CartItem {
	var out []*pb.CartItem
	for i, id := range ids {
		out = append(out, &pb.CartItem{ProductId: id, Quantity: int32(i + 1)})
	}
	return out
}

func TestEveryLineLookedUpOnceInOrder(t *testing.T) {
	buffer := withLog(t)
	rbPropagation = PropagationPassthrough
	f := &fakeCatalog{prices: map[string]int64{"a": nanosPerDollar, "b": 2 * nanosPerDollar, "c": 3 * nanosPerDollar}}
	s := &server{catalog: f}
	q, err := s.quoteFromCatalog(context.Background(), items("a", "b", "c"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(f.calls, ",") != "a,b,c" {
		t.Fatalf("lookups %v, want a,b,c (one per line, in order)", f.calls)
	}

	if q != (Quote{9, 27}) {
		t.Fatalf("quote %v", q)
	}
	r := quoteRecords(t, buffer)[0]
	if !r.OK || r.Items != 3 || len(r.Lines) != 3 || r.Dollars != 9 || r.Cents != 27 || r.Code != "OK" {
		t.Fatalf("record %+v", r)
	}
}

func TestFirstFailureStopsLookupsAndPropagates(t *testing.T) {
	for _, c := range []struct {
		variant string
		want    codes.Code
	}{{PropagationPassthrough, codes.Unavailable}, {PropagationInternal, codes.Internal}} {
		buffer := withLog(t)
		rbPropagation = c.variant
		f := &fakeCatalog{prices: map[string]int64{"a": 1, "b": 1, "c": 1}, failAt: 2, failWith: codes.Unavailable}
		s := &server{catalog: f}
		_, err := s.quoteFromCatalog(context.Background(), items("a", "b", "c"))
		if status.Code(err) != c.want {
			t.Errorf("%s: code %v, want %v", c.variant, status.Code(err), c.want)
		}
		if len(f.calls) != 2 {
			t.Errorf("%s: %d lookups, want 2 (stop at the first failure)", c.variant, len(f.calls))
		}
		r := quoteRecords(t, buffer)[0]
		if r.OK || r.Code != c.want.String() || r.Propagation != c.variant || len(r.Lines) != 1 {
			t.Errorf("%s: record %+v", c.variant, r)
		}
	}
}

func TestQuoteRecordCarriesWorkflowAndScope(t *testing.T) {
	buffer := withLog(t)
	rbPropagation = PropagationPassthrough
	md := metadata.Pairs(rbclient.HeaderWorkflow, "w", rbclient.HeaderNode, "checkout", rbclient.HeaderEdge, "shipping.GetQuote",
		rbclient.HeaderCall, "1", rbclient.HeaderAttempt, "2", rbclient.HeaderScope, "step:order>frontend/checkout.PlaceOrder/1/1")
	ctx := metadata.NewIncomingContext(context.Background(), md)
	s := &server{catalog: &fakeCatalog{prices: map[string]int64{"a": 1}}}
	if _, err := s.quoteFromCatalog(ctx, items("a")); err != nil {
		t.Fatal(err)
	}
	r := quoteRecords(t, buffer)[0]
	want := "step:order>frontend/checkout.PlaceOrder/1/1>checkout/shipping.GetQuote/1/2"
	if r.Workflow != "w" || r.Scope != want {
		t.Fatalf("record wf=%q scope=%q, want w and %q", r.Workflow, r.Scope, want)
	}
}
