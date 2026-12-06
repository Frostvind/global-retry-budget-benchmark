/*
 * Global Retry Budget Benchmark
 * File: budget.go
 * Description: Asks the coordinator (or a local budget) for one retry token
 * before every retry.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

type AcquireRequest struct {
	Node     string `json:"node"`
	Edge     string `json:"edge"`
	Workflow string `json:"workflow"`
	Scope    string `json:"scope"`
	Purpose  string `json:"purpose"`
	Call     int    `json:"call"`
	Attempt  int    `json:"attempt"`
}

type AcquireResult struct {
	Granted    bool    `json:"granted"`
	Bucket     string  `json:"bucket"`
	TokensLeft float64 `json:"tokens_left"`
	Error      string  `json:"error,omitempty"`

	ErrorKind string `json:"error_kind,omitempty"`
}

const (
	ErrorTimeout    = "timeout"
	ErrorConnection = "connection"
	ErrorHTTP       = "http"
	ErrorDecode     = "decode"
)

func requestError(ctx context.Context, err error) AcquireResult {
	kind := ErrorConnection
	var urlError *url.Error
	if errors.Is(err, context.DeadlineExceeded) || ctx.Err() == context.DeadlineExceeded || (errors.As(err, &urlError) && urlError.Timeout()) {
		kind = ErrorTimeout
	}
	return AcquireResult{Error: err.Error(), ErrorKind: kind}
}

type Budget interface {
	Acquire(ctx context.Context, req AcquireRequest) AcquireResult
}

type UnlimitedLocal struct{}

func (UnlimitedLocal) Acquire(context.Context, AcquireRequest) AcquireResult {
	return AcquireResult{Granted: true, Bucket: "unlimited-local", TokensLeft: -1}
}

type CoordinatorBudget struct {
	URL     string
	Timeout time.Duration
	Client  *http.Client
}

func NewCoordinatorBudget(url string, timeout time.Duration) *CoordinatorBudget {
	return &CoordinatorBudget{
		URL:     url,
		Timeout: timeout,
		Client: &http.Client{Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		}},
	}
}

func (budget *CoordinatorBudget) Acquire(ctx context.Context, request AcquireRequest) AcquireResult {
	ctx, cancel := context.WithTimeout(ctx, budget.Timeout)
	defer cancel()
	requestBody, _ := json.Marshal(request)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, budget.URL+"/acquire", bytes.NewReader(requestBody))
	if err != nil {
		return AcquireResult{Error: err.Error()}
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	response, err := budget.Client.Do(httpRequest)
	if err != nil {
		return requestError(ctx, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return AcquireResult{Error: fmt.Sprintf("coordinator returned HTTP %d", response.StatusCode), ErrorKind: ErrorHTTP}
	}
	var acquireResult AcquireResult
	if err := json.NewDecoder(response.Body).Decode(&acquireResult); err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return requestError(ctx, err)
		}
		return AcquireResult{Error: err.Error(), ErrorKind: ErrorDecode}
	}
	return acquireResult
}
