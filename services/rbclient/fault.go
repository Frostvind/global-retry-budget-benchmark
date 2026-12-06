/*
 * Global Retry Budget Benchmark
 * File: fault.go
 * Description: Decides deterministic fault injection and the retry backoff from
 * seeded hashes.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

const FaultHeader = "x-envoy-fault-abort-grpc-request"

const FaultStatus = "14"

func Uniform(hashInput string) float64 {
	sum := sha256.Sum256([]byte(hashInput))
	return float64(binary.BigEndian.Uint64(sum[:8])) / float64(1<<64)
}

func FaultKey(seed uint64, workflow, scope, edge string, call, attempt int) string {
	return buildHashKey("fault", seed, workflow, scope, edge, call, attempt)
}

func InjectFault(seed uint64, workflow, scope, edge string, call, attempt int, p float64) bool {
	if p <= 0 {
		return false
	}
	return Uniform(FaultKey(seed, workflow, scope, edge, call, attempt)) < p
}

func jitterFraction(seed uint64, workflow, scope, edge string, call, attempt int) float64 {
	return Uniform(buildHashKey("jitter", seed, workflow, scope, edge, call, attempt))
}

func buildHashKey(kind string, seed uint64, workflow, scope, edge string, call, attempt int) string {
	if scope == "" {
		return fmt.Sprintf("%s|%d|%s|%s|%d|%d", kind, seed, workflow, edge, call, attempt)
	}
	return fmt.Sprintf("%s|%d|%s|%s|%s|%d|%d", kind, seed, workflow, scope, edge, call, attempt)
}
