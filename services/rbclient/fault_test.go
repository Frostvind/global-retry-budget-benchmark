/*
 * Global Retry Budget Benchmark
 * File: fault_test.go
 * Description: Tests the fault decision and the backoff against independently
 * computed values.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"math"
	"testing"
)

func TestUniformMatchesPythonReference(t *testing.T) {
	vectors := map[string]float64{
		"fault|1|p1c-0000|cart.GetCart|1|1":           0.9651993151895799,
		"fault|1|p1c-0007|currency.Convert|3|2":       0.24142223341458907,
		"fault|42|wf-a|productcatalog.GetProduct|2|1": 0.6233566570221999,
		"jitter|7|wf-b|shipping.GetQuote|1|2":         0.7280725029633375,
		"":                                            0.8894159948913374,
	}
	for hashInput, want := range vectors {
		if got := Uniform(hashInput); math.Abs(got-want) > 1e-15 {
			t.Errorf("Uniform(%q) = %v, want %v", hashInput, got, want)
		}
	}
}

func TestFaultKeyFormat(t *testing.T) {
	if got := FaultKey(1, "p1c-0000", "", "cart.GetCart", 1, 1); got != "fault|1|p1c-0000|cart.GetCart|1|1" {
		t.Fatalf("FaultKey = %q", got)
	}
}

func TestInjectFaultExtremes(t *testing.T) {
	for i := 0; i < 1000; i++ {
		if InjectFault(1, "wf", "", "cart.GetCart", i, 1, 0) {
			t.Fatal("p = 0 must never inject")
		}
		if !InjectFault(1, "wf", "", "cart.GetCart", i, 1, 1) {
			t.Fatal("p = 1 must always inject")
		}
	}
}

func TestInjectFaultIsDeterministicAndCalibrated(t *testing.T) {
	const n, p = 200000, 0.3
	hits := 0
	for i := 0; i < n; i++ {
		a := InjectFault(9, "wf", "", "currency.Convert", i, 1, p)
		if a != InjectFault(9, "wf", "", "currency.Convert", i, 1, p) {
			t.Fatal("same key gave different decisions")
		}
		if a {
			hits++
		}
	}
	got := float64(hits) / n

	if tol := 5 * math.Sqrt(p*(1-p)/n); math.Abs(got-p) > tol {
		t.Fatalf("empirical rate %v, want %v ± %v", got, p, tol)
	}
}

func TestDifferentAttemptsAreIndependentKeys(t *testing.T) {
	if FaultKey(1, "wf", "", "e", 1, 1) == FaultKey(1, "wf", "", "e", 1, 2) {
		t.Fatal("attempt must be part of the key")
	}
	if FaultKey(1, "wf", "", "e", 1, 1) == FaultKey(2, "wf", "", "e", 1, 1) {
		t.Fatal("seed must be part of the key")
	}
}
