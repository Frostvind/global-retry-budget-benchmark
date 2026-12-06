/*
 * Global Retry Budget Benchmark
 * File: interceptor.go
 * Description: Is the gRPC client interceptor: workflow metadata, fault
 * headers, retries and budget requests for every call.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func UnaryClientInterceptor(configuration Config, budget Budget, log *Logger) grpc.UnaryClientInterceptor {
	return UnaryClientInterceptorWith(configuration, budget, log, nil)
}

func NodeInterceptor(configuration Config, budget Budget, log *Logger) grpc.UnaryClientInterceptor {
	log.StartMarks(configuration, configuration.MarkInterval)
	var rep *Reporter
	if configuration.BudgetMode == BudgetCoordinator && configuration.CoordinatorURL != "" && configuration.ReportInterval > 0 {
		rep = NewReporter(configuration, log)
		rep.Start()
	}
	return UnaryClientInterceptorWith(configuration, budget, log, rep)
}

func UnaryClientInterceptorWith(configuration Config, budget Budget, log *Logger, rep *Reporter) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, request, reply any, clientConnection *grpc.ClientConn, invoker grpc.UnaryInvoker, callOptions ...grpc.CallOption) error {
		edge := EdgeFromMethod(method)
		eligible := configuration.RetryEdges[edge]
		wf, scope, call := "none", "", 0
		if w := WorkflowFrom(ctx); w != nil {
			wf, scope, call = w.ID, w.Scope, w.NextCall(edge)
		}
		purpose := PurposeFrom(ctx)
		maxAttempts := 1
		if eligible {
			maxAttempts = configuration.MaxAttempts
		}

		for attempt := 1; ; attempt++ {
			inject := eligible && wf != "none" && InjectFault(configuration.Seed, wf, scope, edge, call, attempt, configuration.FaultRate(wf, edge))
			metadataPairs := []string{
				HeaderWorkflow, wf,
				HeaderNode, configuration.Node,
				HeaderEdge, edge,
				HeaderCall, strconv.Itoa(call),
				HeaderAttempt, strconv.Itoa(attempt),
				HeaderPurpose, purpose,
			}
			if scope != "" {
				metadataPairs = append(metadataPairs, HeaderScope, scope)
			}
			if inject {
				metadataPairs = append(metadataPairs, FaultHeader, FaultStatus)
			}
			actx := metadata.AppendToOutgoingContext(ctx, metadataPairs...)
			cancel := func() {}
			if configuration.AttemptTimeout > 0 {
				actx, cancel = context.WithTimeout(actx, configuration.AttemptTimeout)
			}
			start := time.Now()
			err := invoker(actx, method, request, reply, clientConnection, callOptions...)
			cancel()

			code := status.Code(err)
			if rep != nil && eligible && attempt == 1 {
				rep.Observe(edge, err != nil)
			}
			record := AttemptRecord{
				RB: "attempt", TS: now(), Run: configuration.RunID, Node: configuration.Node, Workflow: wf,
				Scope: scope, Purpose: purpose,
				Edge: edge, Call: call, Attempt: attempt, Eligible: eligible,
				FaultInjected: inject, Code: code.String(), LatencyMs: durationMilliseconds(time.Since(start)),
			}

			if err == nil || !eligible || code != codes.Unavailable {
				record.Decision = DecisionFinal
				log.write(record)
				return err
			}
			if attempt >= maxAttempts {
				record.Decision = DecisionMaxAttempts
				log.write(record)
				return err
			}

			aStart := time.Now()
			res := budget.Acquire(ctx, AcquireRequest{Node: configuration.Node, Edge: edge, Workflow: wf, Scope: scope, Purpose: purpose, Call: call, Attempt: attempt + 1})
			record.AcquireMs = durationMilliseconds(time.Since(aStart))
			record.Bucket, record.TokensLeft, record.BudgetError, record.BudgetErrorKind = res.Bucket, res.TokensLeft, res.Error, res.ErrorKind
			switch {
			case res.Error != "":
				record.Decision = DecisionBudgetError
			case !res.Granted:
				record.Decision = DecisionDenied
			default:
				record.Decision = DecisionGranted
			}
			if record.Decision != DecisionGranted {
				log.write(record)
				return err
			}

			wait := configuration.Backoff(wf, scope, edge, call, attempt+1)
			record.BackoffMs = durationMilliseconds(wait)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				record.Decision = DecisionCanceled
				log.write(record)
				return err
			case <-timer.C:
			}
			log.write(record)
		}
	}
}
