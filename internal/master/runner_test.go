package master

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"backuphub/internal/config"
	"backuphub/internal/metrics"
	"backuphub/internal/payload"
	"backuphub/internal/slaver"
)

func TestRunOnceCompletesFullThenIncrementalBackup(t *testing.T) {
	slaverCfg := config.SlaverConfig{
		NodeID:        "node-a",
		BearerToken:   "secret",
		MaxBackupSize: config.Size{Bytes: 1024 * 1024},
	}
	server := httptest.NewServer(slaver.NewHandler(slaverCfg, slog.Default(), metrics.NewRegistry("slaver")))
	defer server.Close()

	cfg := testMasterConfig(server.URL)
	runner := NewRunner(cfg, slog.Default())

	first, err := runner.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first.BackupType != BackupTypeFull {
		t.Fatalf("first backup type=%s want full", first.BackupType)
	}
	if first.Bytes != 4096 {
		t.Fatalf("first bytes=%d want 4096", first.Bytes)
	}
	wantFirst, err := payload.HashHex(first.Seed, first.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if first.SHA256 != wantFirst {
		t.Fatalf("first sha256=%s want %s", first.SHA256, wantFirst)
	}

	second, err := runner.RunOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second.BackupType != BackupTypeIncremental {
		t.Fatalf("second backup type=%s want incremental", second.BackupType)
	}
	if second.Bytes != 1024 {
		t.Fatalf("second bytes=%d want 1024", second.Bytes)
	}
}

func TestRunOnceMarksUnhealthyAfterFailures(t *testing.T) {
	cfg := testMasterConfig("http://127.0.0.1:1")
	cfg.BackupPolicy.Retries = 0
	cfg.BackupPolicy.UnhealthyAfter = 1
	runner := NewRunner(cfg, slog.Default())

	if _, err := runner.RunOnce(context.Background()); err == nil {
		t.Fatal("expected first run to fail")
	}
	if _, err := runner.RunOnce(context.Background()); err == nil {
		t.Fatal("expected no healthy slaver targets")
	}
}

func TestRunSchedulesEachTargetIndependently(t *testing.T) {
	var nodeA atomic.Int32
	var nodeB atomic.Int32
	var doneOnce sync.Once
	done := make(chan struct{})
	notify := func() {
		if nodeA.Load() > 0 && nodeB.Load() > 0 {
			doneOnce.Do(func() { close(done) })
		}
	}

	serverA := newCountingBackupServer(t, "secret", &nodeA, notify)
	defer serverA.Close()
	serverB := newCountingBackupServer(t, "secret", &nodeB, notify)
	defer serverB.Close()

	cfg := testMasterConfig(serverA.URL)
	cfg.Slavers = append(cfg.Slavers, config.SlaverTarget{
		ID:          "node-b",
		URL:         serverB.URL,
		BearerToken: "secret",
		DatasetID:   "dataset-b",
	})
	cfg.BackupPolicy.Concurrency = 2
	runner := NewRunner(cfg, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- runner.Run(ctx)
	}()

	select {
	case <-done:
		cancel()
	case <-time.After(time.Second):
		cancel()
		t.Fatal("timed out waiting for both targets to receive backups")
	}

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("runner returned unexpected error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runner did not stop after context cancellation")
	}
}

func TestMetricsHandlerExposesMasterMetrics(t *testing.T) {
	cfg := testMasterConfig("http://127.0.0.1:1")
	cfg.Metrics.Enabled = true
	cfg.Metrics.ListenAddr = "127.0.0.1:0"
	runner := NewRunner(cfg, slog.Default())
	runner.metrics.RecordJob(BackupTypeFull, "success", 1234, time.Second)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	runner.metricsRoutes().ServeHTTP(rec, req)

	body := rec.Body.String()
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status=%d body=%s", rec.Code, body)
	}
	if !strings.Contains(body, `backup_jobs_total{role="master",backup_type="full",status="success"} 1`) {
		t.Fatalf("metrics did not include master job counter:\n%s", body)
	}
	if !strings.Contains(body, `backup_bytes_total{role="master",backup_type="full",status="success"} 1234`) {
		t.Fatalf("metrics did not include master byte counter:\n%s", body)
	}
}

func newCountingBackupServer(t *testing.T, token string, count *atomic.Int32, notify func()) *httptest.Server {
	t.Helper()

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/backup" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		q := r.URL.Query()
		size, err := strconv.ParseInt(q.Get("size"), 10, 64)
		if err != nil {
			http.Error(w, "invalid size", http.StatusBadRequest)
			return
		}
		seed, err := strconv.ParseInt(q.Get("seed"), 10, 64)
		if err != nil {
			http.Error(w, "invalid seed", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		if _, err := io.Copy(w, payload.NewReader(seed, size)); err != nil {
			return
		}
		count.Add(1)
		notify()
	}))
}

func testMasterConfig(targetURL string) config.MasterConfig {
	cfg := config.MasterConfig{
		ControllerID: "test-master",
		Slavers: []config.SlaverTarget{
			{
				ID:          "node-a",
				URL:         targetURL,
				BearerToken: "secret",
				DatasetID:   "dataset-a",
			},
		},
		BackupPolicy: config.BackupPolicy{
			MinInterval:        config.Duration{Duration: time.Millisecond},
			MaxInterval:        config.Duration{Duration: time.Millisecond},
			FullEvery:          config.Duration{Duration: time.Hour},
			IncrementalRatio:   1,
			FullSizeMin:        config.Size{Bytes: 4096},
			FullSizeMax:        config.Size{Bytes: 4096},
			IncrementalSizeMin: config.Size{Bytes: 1024},
			IncrementalSizeMax: config.Size{Bytes: 1024},
			Concurrency:        1,
			RequestTimeout:     config.Duration{Duration: time.Second},
			Retries:            0,
			UnhealthyAfter:     3,
			UnhealthyCooldown:  config.Duration{Duration: time.Minute},
		},
	}
	return cfg
}
