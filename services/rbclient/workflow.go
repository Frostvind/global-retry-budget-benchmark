/*
 * Global Retry Budget Benchmark
 * File: workflow.go
 * Description: Carries the workflow ID, scope and purpose of every call between
 * services.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"context"
	"strings"
	"sync"

	"google.golang.org/grpc/metadata"
)

const (
	HeaderWorkflow = "x-workflow-id"
	HeaderNode     = "x-rb-node"
	HeaderEdge     = "x-rb-edge"
	HeaderCall     = "x-rb-call"
	HeaderAttempt  = "x-rb-attempt"

	HeaderScope = "x-rb-scope"

	HeaderPurpose = "x-rb-purpose"
)

const (
	PurposeCritical        = "critical"
	PurposeRecommendations = "recommendations"
)

const scopeSep = ">"

type Workflow struct {
	ID string

	Scope    string
	mu       sync.Mutex
	counters map[string]int
}

type workflowKey struct{}
type purposeKey struct{}

func WithWorkflow(ctx context.Context, id string) context.Context {
	return WithWorkflowScope(ctx, id, "")
}

func WithWorkflowScope(ctx context.Context, id, scope string) context.Context {
	return context.WithValue(ctx, workflowKey{}, &Workflow{ID: id, Scope: scope, counters: map[string]int{}})
}

func WorkflowFrom(ctx context.Context) *Workflow {
	w, _ := ctx.Value(workflowKey{}).(*Workflow)
	return w
}

func (workflow *Workflow) NextCall(edge string) int {
	workflow.mu.Lock()
	defer workflow.mu.Unlock()
	workflow.counters[edge]++
	return workflow.counters[edge]
}

func WithPurpose(ctx context.Context, purpose string) context.Context {
	return context.WithValue(ctx, purposeKey{}, purpose)
}

func PurposeFrom(ctx context.Context) string {
	if p, ok := ctx.Value(purposeKey{}).(string); ok && p != "" {
		return p
	}
	return PurposeCritical
}

func incoming(ctx context.Context, metadataKey string) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(metadataKey); len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

func IncomingWorkflowID(ctx context.Context, fallback string) string {
	if v := incoming(ctx, HeaderWorkflow); v != "" {
		return v
	}
	return fallback
}

func IncomingScope(ctx context.Context) string {
	node := incoming(ctx, HeaderNode)
	if node == "" {
		return ""
	}
	self := strings.Join([]string{node, incoming(ctx, HeaderEdge), incoming(ctx, HeaderCall), incoming(ctx, HeaderAttempt)}, "/")
	if parent := incoming(ctx, HeaderScope); parent != "" {
		return parent + scopeSep + self
	}
	return self
}

func IncomingPurpose(ctx context.Context, fallback string) string {
	if v := incoming(ctx, HeaderPurpose); v != "" {
		return v
	}
	return fallback
}

func EdgeFromMethod(method string) string {
	method = strings.TrimPrefix(method, "/")
	svc, m, ok := strings.Cut(method, "/")
	if !ok {
		return method
	}
	if i := strings.LastIndex(svc, "."); i >= 0 {
		svc = svc[i+1:]
	}
	svc = strings.ToLower(strings.TrimSuffix(svc, "Service"))
	return svc + "." + m
}
