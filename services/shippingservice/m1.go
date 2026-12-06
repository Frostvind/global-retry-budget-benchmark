/*
 * Global Retry Budget Benchmark
 * File: m1.go
 * Description: Makes shipping look up every cart line in the product catalog
 * when it computes a quote (layered retries).
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"time"

	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/shippingservice/genproto"
	"rb.local/rbclient"
)

const (
	baseFeeNanos   = 8_990_000_000
	valuePercent   = 2
	nanosPerCent   = 10_000_000
	nanosPerDollar = 1_000_000_000
)

type quoteLine struct {
	Product    string `json:"product"`
	Quantity   int32  `json:"quantity"`
	PriceNanos int64  `json:"price_nanos"`
}

func QuoteFromLines(lines []quoteLine) Quote {
	total := int64(baseFeeNanos)
	for _, l := range lines {
		total += int64(l.Quantity) * l.PriceNanos * valuePercent / 100
	}
	cents := (total + nanosPerCent/2) / nanosPerCent
	return Quote{Dollars: uint32(cents / 100), Cents: uint32(cents % 100)}
}

type quoteRecord struct {
	RB          string      `json:"rb"`
	TS          string      `json:"ts"`
	Run         string      `json:"run"`
	Node        string      `json:"node"`
	Workflow    string      `json:"wf"`
	Scope       string      `json:"scope"`
	Propagation string      `json:"propagation"`
	Items       int         `json:"items"`
	Lines       []quoteLine `json:"lines"`
	OK          bool        `json:"ok"`
	Code        string      `json:"code"`
	Dollars     uint32      `json:"dollars"`
	Cents       uint32      `json:"cents"`
	DurationMs  float64     `json:"duration_ms"`
}

func (shippingServer *server) quoteFromCatalog(ctx context.Context, items []*pb.CartItem) (Quote, error) {
	wf := rbclient.IncomingWorkflowID(ctx, "none")
	scope := rbclient.IncomingScope(ctx)
	ctx = rbclient.WithWorkflowScope(ctx, wf, scope)
	ctx = rbclient.WithPurpose(ctx, rbclient.IncomingPurpose(ctx, rbclient.PurposeCritical))
	start := time.Now()
	record := quoteRecord{RB: "quote", Run: rbConfig.RunID, Node: "shipping", Workflow: wf, Scope: scope,
		Propagation: rbPropagation, Items: len(items), Lines: []quoteLine{}}

	for _, it := range items {
		p, err := shippingServer.catalog.GetProduct(ctx, &pb.GetProductRequest{Id: it.GetProductId()})
		if err != nil {
			err = propagate(err, it.GetProductId())
			record.Code = status.Code(err).String()
			shippingServer.logQuote(record, start)
			return Quote{}, err
		}
		price := p.GetPriceUsd()
		record.Lines = append(record.Lines, quoteLine{Product: it.GetProductId(), Quantity: it.GetQuantity(),
			PriceNanos: price.GetUnits()*nanosPerDollar + int64(price.GetNanos())})
	}
	q := QuoteFromLines(record.Lines)
	record.OK, record.Code, record.Dollars, record.Cents = true, codes.OK.String(), q.Dollars, q.Cents
	shippingServer.logQuote(record, start)
	return q, nil
}

func propagate(err error, productID string) error {
	if rbPropagation == PropagationInternal {
		return status.Errorf(codes.Internal, "failed to look up product %q for the shipping quote: %v", productID, err)
	}
	return err
}

func (shippingServer *server) logQuote(record quoteRecord, start time.Time) {
	end := time.Now()
	record.TS = end.UTC().Format(time.RFC3339Nano)
	record.DurationMs = float64(end.Sub(start).Microseconds()) / 1000
	rbLog.Write(record)
}
