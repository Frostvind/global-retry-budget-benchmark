/*
 * Global Retry Budget Benchmark
 * File: ledger_test.go
 * Description: Tests the ledger's sequence numbers under concurrent operations.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLedgerSequenceNumbers(t *testing.T) {
	var buffer bytes.Buffer
	clk := newClock()
	c, err := New(p5Config(PolicyAdaptive, 10, 20), clk.Now, &buffer)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				switch i % 4 {
				case 0:
					c.Acquire(AcquireRequest{Node: policyNodes[g%4]})
				case 1:
					_ = c.Report(report(policyNodes[g%4], g*100+i, EdgeCounts{"e", 3, 1}))
				case 2:
					_ = c.Update()
				default:
					c.LogSnapshot()
				}
				clk.Advance(time.Millisecond)
			}
		}(g)
	}
	wg.Wait()
	for i, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatal(err)
		}
		if m["lseq"] != float64(i+1) {
			t.Fatalf("line %d (%v) has lseq %v", i+1, m["rb"], m["lseq"])
		}
	}
}
