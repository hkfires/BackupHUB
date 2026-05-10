package master

import (
	"context"
	"errors"
	"fmt"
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
	"backuphub/internal/traffic"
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

func TestTrafficMonitorTriggersWithoutIntervalWait(t *testing.T) {
	done := make(chan struct{})
	var doneOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/backup" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		doneOnce.Do(func() { close(done) })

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
		_, _ = io.Copy(w, payload.NewReader(seed, size))
	}))
	defer server.Close()

	cfg := testMasterConfig(server.URL)
	cfg.BackupPolicy.Mode = config.BackupModeTrafficMonitor
	cfg.BackupPolicy.MinInterval = config.Duration{Duration: time.Hour}
	cfg.BackupPolicy.MaxInterval = config.Duration{Duration: time.Hour}
	cfg.BackupPolicy.TrafficMonitor = config.TrafficMonitorPolicy{
		SampleWindow:   config.Duration{Duration: time.Millisecond},
		CheckInterval:  config.Duration{Duration: time.Millisecond},
		MaxSkewRatio:   0.1,
		TotalBandwidth: config.Rate{BytesPerSecond: 1_000_000_000},
		Rules: []config.TrafficMonitorRule{
			{MinControlBandwidth: config.Rate{BytesPerSecond: 1}, AddRatio: 0.3},
		},
		BurstDuration: config.Duration{Duration: 20 * time.Millisecond},
		Cooldown:      config.Duration{Duration: time.Hour},
	}
	runner := NewRunner(cfg, slog.Default())
	runner.traffic = &testTrafficReader{values: []traffic.Counters{
		{ReceiveBytes: 0, TransmitBytes: 0},
		{ReceiveBytes: 1_000_000, TransmitBytes: 1_000_000},
	}}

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
		t.Fatal("timed out waiting for traffic monitor to trigger backup")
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

func TestDynamicRateLimitedReaderPausesAndResumes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	limited := newDynamicRateLimitedReader(ctx, strings.NewReader("abc"), 0, 0)
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 1)
		n, err := limited.Read(buf)
		if err != nil {
			done <- err
			return
		}
		if n != 1 || string(buf[:n]) != "a" {
			done <- fmt.Errorf("read %q bytes=%d, want %q bytes=1", string(buf[:n]), n, "a")
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		t.Fatalf("read completed while rate was zero: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	limited.SetRate(1024 * 1024)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not resume after rate increased")
	}
}

func TestDynamicRateLimitedReaderStopsAtBurstDuration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	body := strings.Repeat("x", 1024*1024)
	limited := newDynamicRateLimitedReader(ctx, strings.NewReader(body), 1024, 20*time.Millisecond)
	n, err := io.Copy(io.Discard, limited)
	if err != nil {
		t.Fatal(err)
	}
	if n <= 0 {
		t.Fatal("expected burst reader to copy some bytes")
	}
	if n >= int64(len(body)) {
		t.Fatalf("burst reader copied %d bytes, want less than full body", n)
	}
}

func TestSelectTrafficMonitorTriggerRuleChoosesHighestMatchedThreshold(t *testing.T) {
	p := config.TrafficMonitorPolicy{
		MaxSkewRatio: 0.15,
		Rules: []config.TrafficMonitorRule{
			{MinControlBandwidth: config.Rate{BytesPerSecond: 1250}, AddRatio: 2},
			{MinControlBandwidth: config.Rate{BytesPerSecond: 625000}, AddRatio: 1},
			{MinControlBandwidth: config.Rate{BytesPerSecond: 6250000}, AddRatio: 0.3},
		},
	}
	sample := traffic.Sample{
		ReceiveRateBytesPerSecond:  700000,
		TransmitRateBytesPerSecond: 690000,
		SkewRatio:                  0.02,
	}

	rule, ok := selectTrafficMonitorTriggerRule(sample, p)
	if !ok {
		t.Fatal("expected a matched rule")
	}
	if rule.MinControlBandwidth.BytesPerSecond != 625000 {
		t.Fatalf("matched threshold=%d want 625000", rule.MinControlBandwidth.BytesPerSecond)
	}
	if rule.AddRatio != 1 {
		t.Fatalf("matched add ratio=%f want 1", rule.AddRatio)
	}
}

func TestSelectTrafficMonitorTriggerRuleRequiresBalancedTraffic(t *testing.T) {
	p := config.TrafficMonitorPolicy{
		MaxSkewRatio: 0.15,
		Rules: []config.TrafficMonitorRule{
			{MinControlBandwidth: config.Rate{BytesPerSecond: 1250}, AddRatio: 2},
		},
	}
	sample := traffic.Sample{
		ReceiveRateBytesPerSecond:  700000,
		TransmitRateBytesPerSecond: 1000,
		SkewRatio:                  0.99,
	}

	if _, ok := selectTrafficMonitorTriggerRule(sample, p); ok {
		t.Fatal("expected no rule when traffic is skewed")
	}
}

func TestSelectTrafficMonitorDynamicRuleUsesReceiveRateOnly(t *testing.T) {
	p := config.TrafficMonitorPolicy{
		Rules: []config.TrafficMonitorRule{
			{MinControlBandwidth: config.Rate{BytesPerSecond: 1250}, AddRatio: 2},
			{MinControlBandwidth: config.Rate{BytesPerSecond: 625000}, AddRatio: 1},
			{MinControlBandwidth: config.Rate{BytesPerSecond: 6250000}, AddRatio: 0.3},
		},
	}

	rule, ok := selectTrafficMonitorDynamicRule(7_000_000, p)
	if !ok {
		t.Fatal("expected a matched dynamic rule")
	}
	if rule.MinControlBandwidth.BytesPerSecond != 6250000 {
		t.Fatalf("matched threshold=%d want 6250000", rule.MinControlBandwidth.BytesPerSecond)
	}
	if rule.AddRatio != 0.3 {
		t.Fatalf("matched add ratio=%f want 0.3", rule.AddRatio)
	}

	if _, ok := selectTrafficMonitorDynamicRule(1000, p); ok {
		t.Fatal("expected no dynamic rule below the lowest threshold")
	}
}

type testTrafficReader struct {
	values []traffic.Counters
	index  int
}

func (r *testTrafficReader) Read(context.Context) (traffic.Counters, error) {
	if r.index >= len(r.values) {
		return r.values[len(r.values)-1], nil
	}
	value := r.values[r.index]
	r.index++
	return value, nil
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
