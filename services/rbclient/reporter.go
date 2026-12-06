/*
 * Global Retry Budget Benchmark
 * File: reporter.go
 * Description: Reports each service's first-attempt observations to the
 * coordinator every second.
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
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

type EdgeCounts struct {
	Edge     string `json:"edge"`
	Attempts int    `json:"attempts"`
	Failures int    `json:"failures"`
}

type Report struct {
	Node   string       `json:"node"`
	Run    string       `json:"run"`
	Seq    int          `json:"seq"`
	SentAt string       `json:"sent_at"`
	Edges  []EdgeCounts `json:"edges"`
}

type ReportRecord struct {
	RB    string       `json:"rb"`
	TS    string       `json:"ts"`
	Run   string       `json:"run"`
	Node  string       `json:"node"`
	Seq   int          `json:"seq"`
	Edges []EdgeCounts `json:"edges"`
	OK    bool         `json:"ok"`
	Error string       `json:"error,omitempty"`
}

type Reporter struct {
	cfg    Config
	url    string
	client *http.Client
	log    *Logger
	mu     sync.Mutex
	counts map[string]*EdgeCounts
	seq    int
}

func NewReporter(configuration Config, log *Logger) *Reporter {
	return &Reporter{cfg: configuration, url: configuration.CoordinatorURL + "/report", log: log,
		client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 4}}, counts: map[string]*EdgeCounts{}}
}

func (reporter *Reporter) Observe(edge string, failed bool) {
	reporter.mu.Lock()
	defer reporter.mu.Unlock()
	edgeCounts := reporter.counts[edge]
	if edgeCounts == nil {
		edgeCounts = &EdgeCounts{Edge: edge}
		reporter.counts[edge] = edgeCounts
	}
	edgeCounts.Attempts++
	if failed {
		edgeCounts.Failures++
	}
}

func (reporter *Reporter) take() (int, []EdgeCounts) {
	reporter.mu.Lock()
	defer reporter.mu.Unlock()
	if len(reporter.counts) == 0 {
		return 0, nil
	}
	reporter.seq++
	observedEdges := make([]EdgeCounts, 0, len(reporter.counts))
	for _, edgeCounts := range reporter.counts {
		observedEdges = append(observedEdges, *edgeCounts)
	}
	sort.Slice(observedEdges, func(i, j int) bool { return observedEdges[i].Edge < observedEdges[j].Edge })
	reporter.counts = map[string]*EdgeCounts{}
	return reporter.seq, observedEdges
}

func (reporter *Reporter) Flush() {
	sequenceNumber, edges := reporter.take()
	if edges == nil {
		return
	}
	observationReport := Report{Node: reporter.cfg.Node, Run: reporter.cfg.RunID, Seq: sequenceNumber, SentAt: now(), Edges: edges}
	reportRecord := ReportRecord{RB: "report_sent", TS: observationReport.SentAt, Run: reporter.cfg.RunID, Node: reporter.cfg.Node, Seq: sequenceNumber, Edges: edges}
	if err := reporter.send(observationReport); err != nil {
		reportRecord.Error = err.Error()
	} else {
		reportRecord.OK = true
	}
	reporter.log.write(reportRecord)
}

func (reporter *Reporter) send(observationReport Report) error {
	ctx, cancel := context.WithTimeout(context.Background(), reporter.cfg.ReportTimeout)
	defer cancel()
	body, _ := json.Marshal(observationReport)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, reporter.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := reporter.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("coordinator returned HTTP %d", response.StatusCode)
	}
	return nil
}

func (reporter *Reporter) Start() {
	go func() {
		for range time.Tick(reporter.cfg.ReportInterval) {
			reporter.Flush()
		}
	}()
}
