/*
 * Global Retry Budget Benchmark
 * File: rb_test.go
 * Description: Tests the frontend's retry-budget configuration.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"testing"

	"rb.local/rbclient"
)

func TestFrontendAllowlistExcludesUnsafeCalls(t *testing.T) {
	never := []string{"checkout.PlaceOrder", "cart.AddItem", "cart.EmptyCart", "ad.GetAds", "productcatalog.ListProducts"}
	allowed := map[string]bool{}
	for _, e := range frontendRetryEdges {
		allowed[e] = true
	}
	for _, e := range never {
		if allowed[e] {
			t.Errorf("%s must not be retry-eligible in the frontend", e)
		}
		env := map[string]string{"RB_FAULT_RATES": e + "=0.5"}
		if _, err := rbclient.ConfigFromEnvFunc(func(k string) string { return env[k] }, "frontend", frontendRetryEdges); err == nil {
			t.Errorf("fault rate on %s was accepted", e)
		}
	}
	for _, e := range frontendRetryEdges {
		env := map[string]string{"RB_FAULT_RATES": e + "=0.5"}
		if _, err := rbclient.ConfigFromEnvFunc(func(k string) string { return env[k] }, "frontend", frontendRetryEdges); err != nil {
			t.Errorf("fault rate on allowlisted %s rejected: %v", e, err)
		}
	}
}
