/*
 * Global Retry Budget Benchmark
 * File: rb.go
 * Description: Makes the frontend a retry-owning node: retry interceptor,
 * workflow scope from the x-rb-step header and page records.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"

	"rb.local/rbclient"
)

var frontendRetryEdges = []string{
	"currency.GetSupportedCurrencies",
	"cart.GetCart",
	"recommendation.ListRecommendations",
	"productcatalog.GetProduct",
	"shipping.GetQuote",
	"currency.Convert",
}

var (
	rbConfig rbclient.Config
	rbLog    = rbclient.NewLogger(os.Stdout)

	rbUnary grpc.UnaryClientInterceptor
)

func mustInitRetryBudget() {
	configuration, err := rbclient.ConfigFromEnv("frontend", frontendRetryEdges)
	if err != nil {
		log.Fatalf("retry budget config: %v", err)
	}
	if os.Getenv("GRPC_MAX_ATTEMPTS") != "" || os.Getenv("GRPC_HEDGING_MAX_ATTEMPTS") != "" {
		log.Fatal("GRPC_* native retries must stay blank when the retry-budget interceptor is in use")
	}
	var budget rbclient.Budget = rbclient.UnlimitedLocal{}
	if configuration.BudgetMode == rbclient.BudgetCoordinator {
		budget = rbclient.NewCoordinatorBudget(configuration.CoordinatorURL, configuration.CoordinatorTimeout)
	}
	rbConfig = configuration
	rbUnary = rbclient.NodeInterceptor(configuration, budget, rbLog)
	log.Infof("retry budget: %+v", configuration)
}

func rbPageHandler(next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == baseUrl+"/_healthz" || strings.HasPrefix(r.URL.Path, baseUrl+"/static/") {
			next.ServeHTTP(w, r)
			return
		}
		wf := sessionID(r)
		scope := "path:" + r.URL.Path
		if step := r.Header.Get("x-rb-step"); step != "" {
			scope = "step:" + step
		}
		rr := &responseRecorder{w: w}
		start := time.Now()
		next.ServeHTTP(rr, r.WithContext(rbclient.WithWorkflowScope(r.Context(), wf, scope)))
		status := rr.status
		if status == 0 {
			status = http.StatusOK
		}
		rbLog.Page(rbConfig, wf, scope, r.Method, r.URL.Path, status, start)
	}
}
