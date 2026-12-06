/*
 * Global Retry Budget Benchmark
 * File: logger_test.go
 * Description: Tests the log sequence numbers and the mark records.
 *
 * Author: Victor Månsson
 * Date: 14th September 2026
 * License: Apache License 2.0 (see LICENSE)
 */

package rbclient

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"
)

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (lockedOutput *lockedBuffer) Write(p []byte) (int, error) {
	lockedOutput.mu.Lock()
	defer lockedOutput.mu.Unlock()
	return lockedOutput.b.Write(p)
}

func (lockedOutput *lockedBuffer) String() string {
	lockedOutput.mu.Lock()
	defer lockedOutput.mu.Unlock()
	return lockedOutput.b.String()
}

func lines(s string) []string { return strings.Split(strings.TrimSpace(s), "\n") }

func TestLoggerSequenceNumbersUnderConcurrency(t *testing.T) {
	var buffer lockedBuffer
	l := NewLogger(&buffer)
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				l.write(AttemptRecord{RB: "attempt", Node: "checkout", Call: g, Attempt: i})
			}
		}(g)
	}
	wg.Wait()
	seen := map[uint64]bool{}
	for n, line := range lines(buffer.String()) {
		if !strings.HasPrefix(line, `{"lseq":`) {
			t.Fatalf("line %d does not start with lseq: %s", n, line)
		}
		var r struct {
			Lseq uint64 `json:"lseq"`
			RB   string `json:"rb"`
		}
		if err := json.Unmarshal([]byte(line), &r); err != nil || r.RB != "attempt" {
			t.Fatalf("line %d: %v %s", n, err, line)
		}
		if seen[r.Lseq] {
			t.Fatalf("duplicate lseq %d", r.Lseq)
		}
		if r.Lseq != uint64(n+1) {
			t.Fatalf("line %d has lseq %d: numbers must follow the order of the lines", n, r.Lseq)
		}
		seen[r.Lseq] = true
	}
	if len(seen) != 3200 {
		t.Fatalf("%d records, want 3200", len(seen))
	}
}

func TestLoggerKeepsRecordContent(t *testing.T) {
	var buffer bytes.Buffer
	l := NewLogger(&buffer)
	record := OrderRecord{RB: "order", Workflow: "w<&>", OK: true, DurationMs: 1.5}
	l.Write(record)
	l.Write(struct{}{})
	want, _ := json.Marshal(record)
	got := lines(buffer.String())
	if got[0] != `{"lseq":1,`+string(want[1:]) {
		t.Fatalf("got %s, want lseq + %s", got[0], want)
	}
	if got[1] != `{"lseq":2}` {
		t.Fatalf("empty record gave %s", got[1])
	}
}

func TestMarksAreWritten(t *testing.T) {
	var buffer lockedBuffer
	l := NewLogger(&buffer)
	configuration := testConfig(t, map[string]string{"RB_RUN_ID": "r"})
	l.StartMarks(configuration, 10*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && strings.Count(buffer.String(), `"rb":"mark"`) < 3 {
		time.Sleep(5 * time.Millisecond)
	}
	var m struct {
		Lseq uint64 `json:"lseq"`
		MarkRecord
	}
	ls := lines(buffer.String())
	if len(ls) < 3 {
		t.Fatalf("only %d marks", len(ls))
	}
	if err := json.Unmarshal([]byte(ls[0]), &m); err != nil || m.RB != "mark" || m.Node != "checkout" || m.Run != "r" || m.Lseq != 1 || m.TS == "" {
		t.Fatalf("mark %s (%v)", ls[0], err)
	}
	var nilLogger *Logger
	nilLogger.StartMarks(configuration, time.Millisecond)
	NewLogger(&buffer).StartMarks(configuration, 0)
}

func TestMarkIntervalConfig(t *testing.T) {
	if c := testConfig(t, nil); c.MarkInterval != time.Second {
		t.Fatalf("default mark interval %v, want 1s", c.MarkInterval)
	}
	if c := testConfig(t, map[string]string{"RB_MARK_MS": "0"}); c.MarkInterval != 0 {
		t.Fatal("RB_MARK_MS=0 must switch marks off")
	}
	if _, err := configFrom(func(k string) string { return map[string]string{"RB_MARK_MS": "-1"}[k] }, "checkout", checkoutEdges); err == nil {
		t.Fatal("negative RB_MARK_MS accepted")
	}
}
