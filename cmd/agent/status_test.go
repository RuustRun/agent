package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RuustRun/agent/internal/contract"
	"github.com/RuustRun/agent/internal/docker"
	"github.com/RuustRun/agent/internal/hostfacts"
	"github.com/RuustRun/agent/internal/reconcile"
)

// slowDocker stands in for the engine in a status report: every container's stats and
// logs answer at once, except the "slow" one, whose log read blocks until its context
// ends (the shape of a daemon scanning a huge json-file log).
type slowDocker struct {
	docker.Client // methods the report does not call are left nil
	containers    []docker.Container
}

func (f *slowDocker) List(context.Context) ([]docker.Container, error) { return f.containers, nil }

func (f *slowDocker) Stats(context.Context, string) (contract.CgroupUsage, error) {
	return contract.CgroupUsage{MemoryBytes: 1}, nil
}

func (f *slowDocker) Logs(ctx context.Context, id, _ string) ([]contract.LogLine, error) {
	if id == "slow" {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return []contract.LogLine{{Ts: "2026-12-22T09:00:00Z", Stream: "stdout", Text: "hello from " + id}}, nil
}

func (f *slowDocker) TakeReleaseReports() map[string]*contract.ReleaseReport { return nil }

// One container whose log read hangs must not hold up the heartbeat: the report still
// goes out within the per-container timeout, carries the other containers' lines, and
// leaves the slow container's cursor where it was so its lines are retried next tick.
func TestStatusReportNotHeldUpBySlowContainer(t *testing.T) {
	got := make(chan contract.HostStatus, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var s contract.HostStatus
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &s); err != nil {
			t.Errorf("decoding status: %v", err)
		}
		got <- s
	}))
	defer srv.Close()

	containers := []docker.Container{{ID: "slow", WorkloadID: "w-slow"}}
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
		containers = append(containers, docker.Container{ID: id, WorkloadID: "w-" + id})
	}
	a := &agent{
		cfg:            config{controlPlaneURL: srv.URL, hostID: "h1"},
		docker:         &slowDocker{containers: containers},
		http:           srv.Client(),
		log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		logs:           newLogRing(10),
		restartLimiter: reconcile.NewCrashLoopLimiter(reconcile.DefaultMaxCrashRestarts, 0),
	}

	// The first host facts read on Linux runs apt-check (cached for hours after), which
	// is not what this test times, so warm it up first.
	hostfacts.Detect()

	start := time.Now()
	a.reportStatus(context.Background(), "v1")
	if took := time.Since(start); took > statusReadTimeout+2*time.Second {
		t.Fatalf("status report took %s, want under %s", took, statusReadTimeout+2*time.Second)
	}

	s := <-got
	if len(s.Containers) != len(containers) {
		t.Fatalf("got %d container entries, want %d", len(s.Containers), len(containers))
	}
	for _, c := range s.Containers {
		if c.WorkloadID == "w-slow" {
			if len(c.Logs) != 0 {
				t.Errorf("slow container shipped logs: %v", c.Logs)
			}
			continue
		}
		if len(c.Logs) != 1 || c.Usage.MemoryBytes != 1 {
			t.Errorf("%s: logs=%v usage=%v, want one line and its stats", c.WorkloadID, c.Logs, c.Usage)
		}
	}
	if _, ok := a.logSince["slow"]; ok {
		t.Error("slow container's log cursor advanced; its lines would be skipped")
	}
	if a.logSince["a"] != "2026-12-22T09:00:00Z" {
		t.Errorf("cursor for a = %q, want the newest shipped line", a.logSince["a"])
	}
}
