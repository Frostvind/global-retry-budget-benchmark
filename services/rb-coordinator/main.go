/*
 * Global Retry Budget Benchmark
 * File: main.go
 * Description: Starts the coordinator: configuration from RB_* variables,
 * periodic snapshots and adaptive updates, HTTP endpoints.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	configuration, err := configFromEnv(os.Getenv)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	coordinator, err := New(configuration, time.Now, os.Stdout)
	if err != nil {
		log.Fatalf("coordinator: %v", err)
	}

	snapshotIntervalMilliseconds, err := strconv.Atoi(valueOrDefault(os.Getenv("RB_SNAPSHOT_MS"), "1000"))
	if err != nil || snapshotIntervalMilliseconds <= 0 {
		log.Fatal("RB_SNAPSHOT_MS must be a positive integer")
	}
	go func() {
		for range time.Tick(time.Duration(snapshotIntervalMilliseconds) * time.Millisecond) {
			coordinator.LogSnapshot()
		}
	}()
	if configuration.Policy == PolicyAdaptive {
		go func() {
			for range time.Tick(configuration.Adapt.Update) {
				if err := coordinator.Update(); err != nil {
					log.Printf("adaptive update: %v", err)
				}
			}
		}()
	}

	listenAddress := ":" + valueOrDefault(os.Getenv("PORT"), "8080")
	log.Printf("retry-budget coordinator listening on %s", listenAddress)
	log.Fatal(http.ListenAndServe(listenAddress, newHTTPHandler(coordinator)))
}

func newHTTPHandler(coordinator *Coordinator) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /acquire", func(responseWriter http.ResponseWriter, httpRequest *http.Request) {
		receivedAt := time.Now()
		var request AcquireRequest
		if err := json.NewDecoder(httpRequest.Body).Decode(&request); err != nil {
			http.Error(responseWriter, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(responseWriter, coordinator.AcquireAt(request, receivedAt))
	})
	mux.HandleFunc("POST /report", func(responseWriter http.ResponseWriter, httpRequest *http.Request) {
		var observationReport Report
		if err := json.NewDecoder(httpRequest.Body).Decode(&observationReport); err != nil {
			http.Error(responseWriter, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := coordinator.Report(observationReport); err != nil {
			http.Error(responseWriter, err.Error(), http.StatusBadRequest)
			return
		}
		fmt.Fprint(responseWriter, "ok")
	})
	mux.HandleFunc("GET /state", func(responseWriter http.ResponseWriter, httpRequest *http.Request) {
		writeJSON(responseWriter, coordinator.Snapshot())
	})
	mux.HandleFunc("GET /healthz", func(responseWriter http.ResponseWriter, httpRequest *http.Request) {
		fmt.Fprint(responseWriter, "ok")
	})
	return mux
}

func writeJSON(responseWriter http.ResponseWriter, v any) {
	responseWriter.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(responseWriter).Encode(v)
}

func configFromEnv(getenv func(string) string) (Config, error) {
	configuration := Config{
		RunID:       valueOrDefault(getenv("RB_RUN_ID"), "unset"),
		Policy:      valueOrDefault(getenv("RB_POLICY"), PolicyShared),
		InitialFull: valueOrDefault(getenv("RB_INITIAL"), "full") == "full",
	}
	var err error
	if configuration.Beta, err = strconv.ParseFloat(getenv("RB_BETA"), 64); err != nil {
		return configuration, fmt.Errorf("RB_BETA (tokens per second) is required")
	}
	if configuration.Capacity, err = strconv.ParseFloat(getenv("RB_CAPACITY"), 64); err != nil {
		return configuration, fmt.Errorf("RB_CAPACITY (tokens) is required")
	}
	for _, n := range strings.Split(getenv("RB_NODES"), ",") {
		if n = strings.TrimSpace(n); n != "" {
			configuration.Nodes = append(configuration.Nodes, n)
		}
	}
	if v := getenv("RB_INITIAL"); v != "" && v != "full" && v != "empty" {
		return configuration, fmt.Errorf("RB_INITIAL must be full or empty")
	}

	ms := func(key, fallback string) (time.Duration, error) {
		n, err := strconv.Atoi(valueOrDefault(getenv(key), fallback))
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("%s must be a positive integer", key)
		}
		return time.Duration(n) * time.Millisecond, nil
	}
	num := func(key, fallback string) (float64, error) {
		v, err := strconv.ParseFloat(valueOrDefault(getenv(key), fallback), 64)
		if err != nil {
			return 0, fmt.Errorf("%s must be a number", key)
		}
		return v, nil
	}
	a := &configuration.Adapt
	if a.Window, err = ms("RB_ADAPT_WINDOW_MS", "6000"); err != nil {
		return configuration, err
	}
	if a.Update, err = ms("RB_ADAPT_UPDATE_MS", "1000"); err != nil {
		return configuration, err
	}
	if a.Prior, err = num("RB_ADAPT_PRIOR", "20"); err != nil {
		return configuration, err
	}
	if a.Epsilon, err = num("RB_ADAPT_EPSILON", "0.01"); err != nil {
		return configuration, err
	}
	if a.MinShare, err = num("RB_ADAPT_MIN_SHARE", "0.05"); err != nil {
		return configuration, err
	}
	return configuration, nil
}

func valueOrDefault(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
