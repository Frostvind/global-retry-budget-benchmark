/*
 * Global Retry Budget Benchmark
 * File: config.go
 * Description: Reads and checks the RB_* configuration of a retry- owning
 * service.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	BudgetCoordinator = "coordinator"

	BudgetUnlimitedLocal = "unlimited-local"
)

type Config struct {
	Node  string
	RunID string
	Seed  uint64

	RetryEdges map[string]bool

	FaultRates map[string]float64

	FaultRates2   map[string]float64
	FaultSwitchAt int

	MaxAttempts       int
	BackoffBase       time.Duration
	BackoffMultiplier float64
	BackoffMax        time.Duration
	BackoffJitter     float64
	AttemptTimeout    time.Duration

	BudgetMode         string
	CoordinatorURL     string
	CoordinatorTimeout time.Duration

	ReportInterval time.Duration
	ReportTimeout  time.Duration

	MarkInterval time.Duration
}

func ConfigFromEnv(node string, retryEdges []string) (Config, error) {
	return configFrom(os.Getenv, node, retryEdges)
}

func ConfigFromEnvFunc(getenv func(string) string, node string, retryEdges []string) (Config, error) {
	return configFrom(getenv, node, retryEdges)
}

func configFrom(getenv func(string) string, node string, retryEdges []string) (Config, error) {
	clientConfig := Config{
		Node:       node,
		RunID:      valueOrDefault(getenv("RB_RUN_ID"), "unset"),
		RetryEdges: map[string]bool{},
		FaultRates: map[string]float64{},
		BudgetMode: valueOrDefault(getenv("RB_BUDGET_MODE"), BudgetCoordinator),
	}
	for _, e := range retryEdges {
		clientConfig.RetryEdges[e] = true
	}
	if n := getenv("RB_NODE"); n != "" && n != node {
		return clientConfig, fmt.Errorf("RB_NODE=%q but this service is %q", n, node)
	}

	var err error
	if clientConfig.Seed, err = strconv.ParseUint(valueOrDefault(getenv("RB_SEED"), "0"), 10, 64); err != nil {
		return clientConfig, fmt.Errorf("RB_SEED: %w", err)
	}
	if clientConfig.MaxAttempts, err = strconv.Atoi(valueOrDefault(getenv("RB_RETRY_MAX_ATTEMPTS"), "1")); err != nil || clientConfig.MaxAttempts < 1 {
		return clientConfig, fmt.Errorf("RB_RETRY_MAX_ATTEMPTS must be an integer >= 1")
	}
	if clientConfig.BackoffBase, err = parseMilliseconds(getenv, "RB_BACKOFF_BASE_MS", "25"); err != nil {
		return clientConfig, err
	}
	if clientConfig.BackoffMax, err = parseMilliseconds(getenv, "RB_BACKOFF_MAX_MS", "1000"); err != nil {
		return clientConfig, err
	}
	if clientConfig.AttemptTimeout, err = parseMilliseconds(getenv, "RB_ATTEMPT_TIMEOUT_MS", "0"); err != nil {
		return clientConfig, err
	}
	if clientConfig.CoordinatorTimeout, err = parseMilliseconds(getenv, "RB_COORDINATOR_TIMEOUT_MS", "50"); err != nil {
		return clientConfig, err
	}
	if clientConfig.BackoffMultiplier, err = strconv.ParseFloat(valueOrDefault(getenv("RB_BACKOFF_MULTIPLIER"), "2"), 64); err != nil || clientConfig.BackoffMultiplier < 1 {
		return clientConfig, fmt.Errorf("RB_BACKOFF_MULTIPLIER must be a number >= 1")
	}
	if clientConfig.BackoffJitter, err = strconv.ParseFloat(valueOrDefault(getenv("RB_BACKOFF_JITTER"), "0"), 64); err != nil || clientConfig.BackoffJitter < 0 || clientConfig.BackoffJitter > 1 {
		return clientConfig, fmt.Errorf("RB_BACKOFF_JITTER must be in [0, 1]")
	}

	if clientConfig.FaultRates, err = parseRates(getenv, "RB_FAULT_RATES", node, clientConfig.RetryEdges); err != nil {
		return clientConfig, err
	}
	if clientConfig.FaultRates2, err = parseRates(getenv, "RB_FAULT_RATES_2", node, clientConfig.RetryEdges); err != nil {
		return clientConfig, err
	}
	clientConfig.FaultSwitchAt = -1
	if v := getenv("RB_FAULT_SWITCH_AT"); v != "" {
		if clientConfig.FaultSwitchAt, err = strconv.Atoi(v); err != nil || clientConfig.FaultSwitchAt < 0 {
			return clientConfig, fmt.Errorf("RB_FAULT_SWITCH_AT must be an integer >= 0")
		}
	}
	if (len(clientConfig.FaultRates2) > 0) != (clientConfig.FaultSwitchAt >= 0) {
		return clientConfig, fmt.Errorf("RB_FAULT_RATES_2 and RB_FAULT_SWITCH_AT must be set together")
	}
	if clientConfig.ReportInterval, err = parseMilliseconds(getenv, "RB_REPORT_MS", "1000"); err != nil {
		return clientConfig, err
	}
	if clientConfig.ReportTimeout, err = parseMilliseconds(getenv, "RB_REPORT_TIMEOUT_MS", "1000"); err != nil {
		return clientConfig, err
	}
	if clientConfig.MarkInterval, err = parseMilliseconds(getenv, "RB_MARK_MS", "1000"); err != nil {
		return clientConfig, err
	}

	switch clientConfig.BudgetMode {
	case BudgetCoordinator:
		clientConfig.CoordinatorURL = getenv("RB_COORDINATOR_URL")
		if clientConfig.CoordinatorURL == "" && clientConfig.MaxAttempts > 1 {
			return clientConfig, fmt.Errorf("RB_COORDINATOR_URL is required when retries are enabled")
		}
	case BudgetUnlimitedLocal:
	default:
		return clientConfig, fmt.Errorf("RB_BUDGET_MODE must be %q or %q", BudgetCoordinator, BudgetUnlimitedLocal)
	}
	return clientConfig, nil
}

func parseRates(getenv func(string) string, environmentVariable, node string, allowed map[string]bool) (map[string]float64, error) {
	rates := map[string]float64{}
	for _, pair := range strings.Split(getenv(environmentVariable), ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		edge, val, ok := strings.Cut(pair, "=")
		if !ok {
			return nil, fmt.Errorf("%s: %q is not edge=rate", environmentVariable, pair)
		}
		if !allowed[edge] {
			return nil, fmt.Errorf("%s: %q is not a retry-eligible edge of %s (allowed: %s)", environmentVariable, edge, node, strings.Join(sortedKeys(allowed), ", "))
		}
		p, err := strconv.ParseFloat(val, 64)
		if err != nil || p < 0 || p > 1 {
			return nil, fmt.Errorf("%s: rate for %s must be in [0, 1]", environmentVariable, edge)
		}
		rates[edge] = p
	}
	return rates, nil
}

func WorkflowIndex(workflow string) int {
	i := strings.LastIndex(workflow, "-")
	n, err := strconv.Atoi(workflow[i+1:])
	if err != nil || n < 0 {
		return -1
	}
	return n
}

func (clientConfiguration Config) FaultRate(workflow, edge string) float64 {
	if clientConfiguration.FaultSwitchAt >= 0 && WorkflowIndex(workflow) >= clientConfiguration.FaultSwitchAt {
		return clientConfiguration.FaultRates2[edge]
	}
	return clientConfiguration.FaultRates[edge]
}

func (clientConfiguration Config) Backoff(workflow, scope, edge string, call, attempt int) time.Duration {
	d := float64(clientConfiguration.BackoffBase)
	for i := 2; i < attempt; i++ {
		d *= clientConfiguration.BackoffMultiplier
	}
	if d > float64(clientConfiguration.BackoffMax) {
		d = float64(clientConfiguration.BackoffMax)
	}
	if clientConfiguration.BackoffJitter > 0 {
		d *= 1 - clientConfiguration.BackoffJitter*jitterFraction(clientConfiguration.Seed, workflow, scope, edge, call, attempt)
	}
	return time.Duration(d)
}

func valueOrDefault(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

func parseMilliseconds(getenv func(string) string, environmentVariable, fallback string) (time.Duration, error) {
	n, err := strconv.Atoi(valueOrDefault(getenv(environmentVariable), fallback))
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be an integer >= 0", environmentVariable)
	}
	return time.Duration(n) * time.Millisecond, nil
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
