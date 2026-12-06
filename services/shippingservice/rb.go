/*
 * Global Retry Budget Benchmark
 * File: rb.go
 * Description: Makes shippingservice a retry-owning node and sets how a failed
 * lookup is reported to its callers.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"context"
	"os"
	"time"

	"google.golang.org/grpc"

	"rb.local/rbclient"
)

var shippingRetryEdges = []string{"productcatalog.GetProduct"}

const (
	PropagationPassthrough = "passthrough"
	PropagationInternal    = "internal"
)

var (
	rbConfig      rbclient.Config
	rbLog         = rbclient.NewLogger(os.Stdout)
	rbPropagation string
)

func mustInitRetryBudget() *grpc.ClientConn {
	catalogAddr := os.Getenv("PRODUCT_CATALOG_SERVICE_ADDR")
	if catalogAddr == "" {
		log.Fatal("PRODUCT_CATALOG_SERVICE_ADDR is required (M1: GetQuote looks up products)")
	}
	configuration, err := rbclient.ConfigFromEnv("shipping", shippingRetryEdges)
	if err != nil {
		log.Fatalf("retry budget config: %v", err)
	}
	switch rbPropagation = os.Getenv("RB_PROPAGATION"); rbPropagation {
	case PropagationPassthrough, PropagationInternal:
	default:
		log.Fatalf("RB_PROPAGATION must be %q or %q, got %q", PropagationPassthrough, PropagationInternal, rbPropagation)
	}
	var budget rbclient.Budget = rbclient.UnlimitedLocal{}
	if configuration.BudgetMode == rbclient.BudgetCoordinator {
		budget = rbclient.NewCoordinatorBudget(configuration.CoordinatorURL, configuration.CoordinatorTimeout)
	}
	rbConfig = configuration
	log.Infof("retry budget: %+v propagation=%s", configuration, rbPropagation)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, catalogAddr,
		grpc.WithInsecure(),
		grpc.WithChainUnaryInterceptor(rbclient.NodeInterceptor(configuration, budget, rbLog)))
	if err != nil {
		log.Fatalf("grpc: failed to connect %s: %v", catalogAddr, err)
	}
	return conn
}
