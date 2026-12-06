/*
 * Global Retry Budget Benchmark
 * File: log.go
 * Description: Writes the JSON log records (attempts, orders, pages, marks)
 * with sequence numbers.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"encoding/json"
	"io"
	"strconv"
	"sync"
	"time"
)

const (
	DecisionFinal       = "final"
	DecisionMaxAttempts = "max_attempts"
	DecisionGranted     = "granted"
	DecisionDenied      = "denied"
	DecisionBudgetError = "budget_error"
	DecisionCanceled    = "canceled"
)

type AttemptRecord struct {
	RB            string  `json:"rb"`
	TS            string  `json:"ts"`
	Run           string  `json:"run"`
	Node          string  `json:"node"`
	Workflow      string  `json:"wf"`
	Scope         string  `json:"scope"`
	Purpose       string  `json:"purpose"`
	Edge          string  `json:"edge"`
	Call          int     `json:"call"`
	Attempt       int     `json:"attempt"`
	Eligible      bool    `json:"eligible"`
	FaultInjected bool    `json:"fault_injected"`
	Code          string  `json:"code"`
	LatencyMs     float64 `json:"latency_ms"`
	Decision      string  `json:"decision"`
	AcquireMs     float64 `json:"acquire_ms,omitempty"`
	Bucket        string  `json:"bucket,omitempty"`
	TokensLeft    float64 `json:"tokens_left,omitempty"`
	BudgetError   string  `json:"budget_error,omitempty"`

	BudgetErrorKind string  `json:"budget_error_kind,omitempty"`
	BackoffMs       float64 `json:"backoff_ms,omitempty"`
}

type OrderRecord struct {
	RB         string  `json:"rb"`
	TS         string  `json:"ts"`
	Run        string  `json:"run"`
	Node       string  `json:"node"`
	Workflow   string  `json:"wf"`
	Scope      string  `json:"scope"`
	OK         bool    `json:"ok"`
	OrderID    string  `json:"order_id,omitempty"`
	Code       string  `json:"code"`
	Start      string  `json:"start"`
	End        string  `json:"end"`
	DurationMs float64 `json:"duration_ms"`
}

type PageRecord struct {
	RB         string  `json:"rb"`
	TS         string  `json:"ts"`
	Run        string  `json:"run"`
	Node       string  `json:"node"`
	Workflow   string  `json:"wf"`
	Scope      string  `json:"scope"`
	Method     string  `json:"method"`
	Path       string  `json:"path"`
	Status     int     `json:"status"`
	Start      string  `json:"start"`
	End        string  `json:"end"`
	DurationMs float64 `json:"duration_ms"`
}

type Logger struct {
	mu  sync.Mutex
	w   io.Writer
	seq uint64
}

func NewLogger(w io.Writer) *Logger { return &Logger{w: w} }

type MarkRecord struct {
	RB   string `json:"rb"`
	TS   string `json:"ts"`
	Run  string `json:"run"`
	Node string `json:"node"`
}

func (logger *Logger) StartMarks(configuration Config, every time.Duration) {
	if logger == nil || every <= 0 {
		return
	}
	go func() {
		for range time.Tick(every) {
			logger.write(MarkRecord{RB: "mark", TS: now(), Run: configuration.RunID, Node: configuration.Node})
		}
	}()
}

func (logger *Logger) Write(v any) { logger.write(v) }

func (logger *Logger) write(v any) {
	if logger == nil {
		return
	}
	b, err := json.Marshal(v)
	if err != nil || len(b) < 2 || b[0] != '{' {
		return
	}
	logger.mu.Lock()
	defer logger.mu.Unlock()
	logger.seq++
	line := make([]byte, 0, len(b)+24)
	line = append(line, `{"lseq":`...)
	line = strconv.AppendUint(line, logger.seq, 10)
	if len(b) > 2 {
		line = append(line, ',')
	}
	line = append(line, b[1:]...)
	line = append(line, '\n')
	_, _ = logger.w.Write(line)
}

func (logger *Logger) Order(configuration Config, workflow, scope string, start time.Time, orderID string, code string) {
	end := time.Now()
	logger.write(OrderRecord{
		RB: "order", TS: formatTimestamp(end), Run: configuration.RunID, Node: configuration.Node, Workflow: workflow, Scope: scope,
		OK: code == "OK", OrderID: orderID, Code: code,
		Start: formatTimestamp(start), End: formatTimestamp(end), DurationMs: durationMilliseconds(end.Sub(start)),
	})
}

func (logger *Logger) Page(configuration Config, workflow, scope, method, path string, status int, start time.Time) {
	end := time.Now()
	logger.write(PageRecord{
		RB: "page", TS: formatTimestamp(end), Run: configuration.RunID, Node: configuration.Node, Workflow: workflow, Scope: scope,
		Method: method, Path: path, Status: status,
		Start: formatTimestamp(start), End: formatTimestamp(end), DurationMs: durationMilliseconds(end.Sub(start)),
	})
}

func now() string { return formatTimestamp(time.Now()) }

func formatTimestamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func durationMilliseconds(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
