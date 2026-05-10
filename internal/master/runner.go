package master

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"backuphub/internal/config"
	"backuphub/internal/metrics"
	"backuphub/internal/traffic"
)

const (
	BackupTypeFull        = "full"
	BackupTypeIncremental = "incremental"
)

type Runner struct {
	cfg     config.MasterConfig
	logger  *slog.Logger
	client  *http.Client
	metrics *metrics.Registry
	traffic traffic.Reader

	mu     sync.Mutex
	rng    *rand.Rand
	states map[string]*targetState
}

type targetState struct {
	LastFullJobID       string
	LastFullAt          time.Time
	LastSuccessJobID    string
	ConsecutiveFailures int
	UnhealthyUntil      time.Time
}

type BackupJob struct {
	ID         string
	Type       string
	DatasetID  string
	Size       int64
	Seed       int64
	BaseJobID  string
	TargetID   string
	TargetURL  string
	Controller string
}

type BackupResult struct {
	JobID                      string
	TargetID                   string
	BackupType                 string
	Seed                       int64
	Bytes                      int64
	SHA256                     string
	Attempts                   int
	Duration                   time.Duration
	DownloadRateBytesPerSecond int64
}

func NewRunner(cfg config.MasterConfig, logger *slog.Logger) *Runner {
	states := make(map[string]*targetState, len(cfg.Slavers))
	for _, target := range cfg.Slavers {
		states[target.ID] = &targetState{}
	}
	return &Runner{
		cfg:     cfg,
		logger:  logger.With("role", "master", "controller_id", cfg.ControllerID),
		client:  &http.Client{},
		metrics: metrics.NewRegistry("master"),
		traffic: traffic.NewSystemReader(cfg.BackupPolicy.TrafficMonitor.Interfaces),
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
		states:  states,
	}
}

func (r *Runner) Run(ctx context.Context) error {
	if r.cfg.BackupPolicy.Mode == config.BackupModeTrafficMonitor {
		return r.runTrafficMonitor(ctx)
	}
	return r.runIntervalSchedules(ctx)
}

func (r *Runner) runIntervalSchedules(ctx context.Context) error {
	concurrency := r.cfg.BackupPolicy.Concurrency
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for _, target := range r.cfg.Slavers {
		target := target
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.runTarget(ctx, target, sem); err != nil && ctx.Err() == nil {
				r.logger.Warn("target scheduler stopped", "target_id", target.ID, "error", err)
			}
		}()
	}

	<-ctx.Done()
	wg.Wait()
	return ctx.Err()
}

func (r *Runner) RunMetrics(ctx context.Context) error {
	if !r.cfg.Metrics.Enabled {
		return nil
	}
	addr := r.cfg.Metrics.ListenAddr
	if addr == "" {
		addr = "0.0.0.0:39080"
	}

	server := &http.Server{
		Addr:              addr,
		Handler:           r.metricsRoutes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	r.logger.Info("master metrics listening", "addr", listener.Addr().String())

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.Serve(listener)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
		return ctx.Err()
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (r *Runner) metricsRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", r.metrics.Handler())
	return mux
}

func (r *Runner) runTarget(ctx context.Context, target config.SlaverTarget, sem chan struct{}) error {
	for {
		wait := r.nextInterval()
		r.logger.Info("next backup scheduled", "target_id", target.ID, "wait_ms", wait.Milliseconds())
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}

		_, err := r.RunOnceForTarget(ctx, target.ID)
		<-sem
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Warn("backup job failed", "target_id", target.ID, "error", err)
		}
	}
}

func (r *Runner) runTrafficMonitor(ctx context.Context) error {
	p := r.cfg.BackupPolicy.TrafficMonitor
	r.logger.Info(
		"master traffic monitor started",
		"sample_window_ms", p.SampleWindow.Duration.Milliseconds(),
		"check_interval_ms", p.CheckInterval.Duration.Milliseconds(),
		"max_skew_ratio", p.MaxSkewRatio,
		"total_bandwidth_bytes_per_second", p.TotalBandwidth.BytesPerSecond,
		"rules", trafficMonitorRulesForLog(p),
		"dynamic_adjust", p.DynamicAdjust,
		"burst_duration_ms", p.BurstDuration.Duration.Milliseconds(),
		"cooldown_ms", p.Cooldown.Duration.Milliseconds(),
	)

	for {
		sample, err := traffic.Measure(ctx, r.traffic, p.SampleWindow.Duration)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Warn("traffic monitor sample failed", "error", err)
			if err := sleepContext(ctx, p.CheckInterval.Duration); err != nil {
				return err
			}
			continue
		}

		rule, matched := selectTrafficMonitorTriggerRule(sample, p)
		downloadRate := int64(0)
		if matched {
			downloadRate = traffic.AdditionalDownloadRateBytesPerSecond(sample, p.TotalBandwidth.BytesPerSecond, rule.AddRatio)
		}
		if !matched || downloadRate <= 0 {
			r.logger.Debug(
				"traffic monitor not ready",
				"receive_rate_bytes_per_second", int64(sample.ReceiveRateBytesPerSecond),
				"transmit_rate_bytes_per_second", int64(sample.TransmitRateBytesPerSecond),
				"total_rate_bytes_per_second", int64(sample.TotalRateBytesPerSecond),
				"skew_ratio", sample.SkewRatio,
				"matched_rule", matched,
				"rule_min_control_bandwidth_bytes_per_second", rule.MinControlBandwidth.BytesPerSecond,
				"rule_add_ratio", rule.AddRatio,
				"candidate_download_rate_bytes_per_second", downloadRate,
			)
			if err := sleepContext(ctx, p.CheckInterval.Duration); err != nil {
				return err
			}
			continue
		}

		r.logger.Info(
			"traffic monitor triggered backup",
			"receive_rate_bytes_per_second", int64(sample.ReceiveRateBytesPerSecond),
			"transmit_rate_bytes_per_second", int64(sample.TransmitRateBytesPerSecond),
			"total_rate_bytes_per_second", int64(sample.TotalRateBytesPerSecond),
			"skew_ratio", sample.SkewRatio,
			"rule_min_control_bandwidth_bytes_per_second", rule.MinControlBandwidth.BytesPerSecond,
			"rule_add_ratio", rule.AddRatio,
			"download_rate_bytes_per_second", downloadRate,
			"burst_duration_ms", p.BurstDuration.Duration.Milliseconds(),
		)

		if _, err := r.runTrafficBurst(ctx, downloadRate); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Warn("traffic monitor burst failed", "error", err)
		}

		if p.Cooldown.Duration > 0 {
			r.logger.Info("traffic monitor cooldown started", "cooldown_ms", p.Cooldown.Duration.Milliseconds())
			if err := sleepContext(ctx, p.Cooldown.Duration); err != nil {
				return err
			}
		}
	}
}

func (r *Runner) runTrafficBurst(ctx context.Context, downloadRateBytesPerSecond int64) (BackupResult, error) {
	target, job, ok := r.nextTrafficBurstJob(time.Now())
	if !ok {
		return BackupResult{}, fmt.Errorf("no healthy slaver targets are available")
	}

	start := time.Now()
	burstDuration := r.cfg.BackupPolicy.TrafficMonitor.BurstDuration.Duration
	result, err := r.executeWithRetry(ctx, target, job, downloadRateBytesPerSecond, burstDuration)
	result.Duration = time.Since(start)
	r.finishJob(target.ID, job, result, err)
	if err != nil {
		return result, err
	}

	r.logger.Info("traffic burst completed", "job_id", result.JobID, "target_id", result.TargetID, "bytes", result.Bytes, "sha256", result.SHA256, "attempts", result.Attempts, "duration_ms", result.Duration.Milliseconds(), "download_rate_bytes_per_second", result.DownloadRateBytesPerSecond)
	return result, nil
}

func (r *Runner) RunOnce(ctx context.Context) (BackupResult, error) {
	return r.runOnce(ctx, 0)
}

func (r *Runner) runOnce(ctx context.Context, downloadRateBytesPerSecond int64) (BackupResult, error) {
	target, job, ok := r.nextJob(time.Now())
	if !ok {
		return BackupResult{}, fmt.Errorf("no healthy slaver targets are available")
	}

	start := time.Now()
	result, err := r.executeWithRetry(ctx, target, job, downloadRateBytesPerSecond, 0)
	result.Duration = time.Since(start)
	r.finishJob(target.ID, job, result, err)
	if err != nil {
		return result, err
	}

	r.logger.Info("backup job completed", "job_id", result.JobID, "target_id", result.TargetID, "backup_type", result.BackupType, "bytes", result.Bytes, "sha256", result.SHA256, "attempts", result.Attempts, "duration_ms", result.Duration.Milliseconds(), "download_rate_bytes_per_second", result.DownloadRateBytesPerSecond)
	return result, nil
}

func (r *Runner) RunOnceForTarget(ctx context.Context, targetID string) (BackupResult, error) {
	target, job, ok := r.nextJobForTarget(targetID, time.Now())
	if !ok {
		return BackupResult{}, fmt.Errorf("no healthy slaver target %q is available", targetID)
	}

	start := time.Now()
	result, err := r.executeWithRetry(ctx, target, job, 0, 0)
	result.Duration = time.Since(start)
	r.finishJob(target.ID, job, result, err)
	if err != nil {
		return result, err
	}

	r.logger.Info("backup job completed", "job_id", result.JobID, "target_id", result.TargetID, "backup_type", result.BackupType, "bytes", result.Bytes, "sha256", result.SHA256, "attempts", result.Attempts, "duration_ms", result.Duration.Milliseconds(), "download_rate_bytes_per_second", result.DownloadRateBytesPerSecond)
	return result, nil
}

func (r *Runner) nextInterval() time.Duration {
	p := r.cfg.BackupPolicy
	r.mu.Lock()
	defer r.mu.Unlock()

	min := p.MinInterval.Duration
	max := p.MaxInterval.Duration
	if max <= min {
		return min
	}
	delta := max - min
	return min + time.Duration(r.rng.Int63n(int64(delta)+1))
}

func (r *Runner) nextJob(now time.Time) (config.SlaverTarget, BackupJob, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	targets := make([]config.SlaverTarget, 0, len(r.cfg.Slavers))
	for _, target := range r.cfg.Slavers {
		state := r.stateForTargetLocked(target.ID)
		if targetIsHealthy(state, now) {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		return config.SlaverTarget{}, BackupJob{}, false
	}

	target := targets[r.rng.Intn(len(targets))]
	state := r.stateForTargetLocked(target.ID)
	return target, r.newJobLocked(target, state, now), true
}

func (r *Runner) nextJobForTarget(targetID string, now time.Time) (config.SlaverTarget, BackupJob, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, target := range r.cfg.Slavers {
		if target.ID != targetID {
			continue
		}
		state := r.stateForTargetLocked(target.ID)
		if !targetIsHealthy(state, now) {
			return config.SlaverTarget{}, BackupJob{}, false
		}
		return target, r.newJobLocked(target, state, now), true
	}

	return config.SlaverTarget{}, BackupJob{}, false
}

func (r *Runner) nextTrafficBurstJob(now time.Time) (config.SlaverTarget, BackupJob, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	targets := make([]config.SlaverTarget, 0, len(r.cfg.Slavers))
	for _, target := range r.cfg.Slavers {
		state := r.stateForTargetLocked(target.ID)
		if targetIsHealthy(state, now) {
			targets = append(targets, target)
		}
	}
	if len(targets) == 0 {
		return config.SlaverTarget{}, BackupJob{}, false
	}

	target := targets[r.rng.Intn(len(targets))]
	return target, r.newTrafficBurstJobLocked(target, now), true
}

func (r *Runner) stateForTargetLocked(targetID string) *targetState {
	state := r.states[targetID]
	if state == nil {
		state = &targetState{}
		r.states[targetID] = state
	}
	return state
}

func targetIsHealthy(state *targetState, now time.Time) bool {
	return state.UnhealthyUntil.IsZero() || now.After(state.UnhealthyUntil)
}

func (r *Runner) newJobLocked(target config.SlaverTarget, state *targetState, now time.Time) BackupJob {
	p := r.cfg.BackupPolicy

	backupType := BackupTypeFull
	baseJobID := ""
	if state.LastFullJobID != "" && now.Sub(state.LastFullAt) < p.FullEvery.Duration {
		if r.rng.Float64() < p.IncrementalRatio {
			backupType = BackupTypeIncremental
			baseJobID = state.LastSuccessJobID
		}
	}

	size := randomRange(r.rng, p.FullSizeMin.Bytes, p.FullSizeMax.Bytes)
	if backupType == BackupTypeIncremental {
		size = randomRange(r.rng, p.IncrementalSizeMin.Bytes, p.IncrementalSizeMax.Bytes)
	}

	job := BackupJob{
		ID:         fmt.Sprintf("%s-%d-%06d", r.cfg.ControllerID, now.UnixNano(), r.rng.Intn(1_000_000)),
		Type:       backupType,
		DatasetID:  target.DatasetID,
		Size:       size,
		Seed:       r.rng.Int63(),
		BaseJobID:  baseJobID,
		TargetID:   target.ID,
		TargetURL:  target.URL,
		Controller: r.cfg.ControllerID,
	}
	return job
}

func (r *Runner) newTrafficBurstJobLocked(target config.SlaverTarget, now time.Time) BackupJob {
	return BackupJob{
		ID:         fmt.Sprintf("%s-burst-%d-%06d", r.cfg.ControllerID, now.UnixNano(), r.rng.Intn(1_000_000)),
		Type:       BackupTypeFull,
		DatasetID:  target.DatasetID,
		Size:       trafficBurstRequestSize(r.cfg.BackupPolicy.TrafficMonitor),
		Seed:       r.rng.Int63(),
		TargetID:   target.ID,
		TargetURL:  target.URL,
		Controller: r.cfg.ControllerID,
	}
}

func trafficBurstRequestSize(p config.TrafficMonitorPolicy) int64 {
	bytes := float64(p.TotalBandwidth.BytesPerSecond) * p.BurstDuration.Duration.Seconds()
	if bytes < 1 {
		return 1
	}
	if bytes > float64(^uint64(0)>>1) {
		return int64(^uint64(0) >> 1)
	}
	return int64(bytes)
}

type trafficMonitorRuleLogValue struct {
	MinControlBandwidthBytesPerSecond int64   `json:"min_control_bandwidth_bytes_per_second"`
	AddRatio                          float64 `json:"add_ratio"`
}

func trafficMonitorRulesForLog(p config.TrafficMonitorPolicy) []trafficMonitorRuleLogValue {
	values := make([]trafficMonitorRuleLogValue, 0, len(p.Rules))
	for _, rule := range p.Rules {
		values = append(values, trafficMonitorRuleLogValue{
			MinControlBandwidthBytesPerSecond: rule.MinControlBandwidth.BytesPerSecond,
			AddRatio:                          rule.AddRatio,
		})
	}
	return values
}

func selectTrafficMonitorTriggerRule(sample traffic.Sample, p config.TrafficMonitorPolicy) (config.TrafficMonitorRule, bool) {
	var selected config.TrafficMonitorRule
	var selectedThreshold int64
	for _, rule := range p.Rules {
		threshold := rule.MinControlBandwidth.BytesPerSecond
		if threshold <= selectedThreshold {
			continue
		}
		if !sample.Balanced(threshold, p.MaxSkewRatio) {
			continue
		}
		selected = rule
		selectedThreshold = threshold
	}
	return selected, selectedThreshold > 0
}

func selectTrafficMonitorDynamicRule(receiveRateBytesPerSecond float64, p config.TrafficMonitorPolicy) (config.TrafficMonitorRule, bool) {
	var selected config.TrafficMonitorRule
	var selectedThreshold int64
	for _, rule := range p.Rules {
		threshold := rule.MinControlBandwidth.BytesPerSecond
		if threshold <= selectedThreshold {
			continue
		}
		if receiveRateBytesPerSecond < float64(threshold) {
			continue
		}
		selected = rule
		selectedThreshold = threshold
	}
	return selected, selectedThreshold > 0
}

func randomRange(rng *rand.Rand, min, max int64) int64 {
	if max <= min {
		return min
	}
	return min + rng.Int63n(max-min+1)
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type dynamicRateLimitedReader struct {
	ctx      context.Context
	reader   io.Reader
	rate     atomic.Int64
	bytes    atomic.Int64
	maxChunk int
	deadline time.Time
}

func newDynamicRateLimitedReader(ctx context.Context, reader io.Reader, rateBytesPerSecond int64, burstDuration time.Duration) *dynamicRateLimitedReader {
	limited := &dynamicRateLimitedReader{
		ctx:      ctx,
		reader:   reader,
		maxChunk: 32 * 1024,
	}
	if burstDuration > 0 {
		limited.deadline = time.Now().Add(burstDuration)
	}
	limited.SetRate(rateBytesPerSecond)
	return limited
}

func (r *dynamicRateLimitedReader) SetRate(rateBytesPerSecond int64) {
	if rateBytesPerSecond < 0 {
		rateBytesPerSecond = 0
	}
	r.rate.Store(rateBytesPerSecond)
}

func (r *dynamicRateLimitedReader) Rate() int64 {
	return r.rate.Load()
}

func (r *dynamicRateLimitedReader) Bytes() int64 {
	return r.bytes.Load()
}

func (r *dynamicRateLimitedReader) Read(p []byte) (int, error) {
	if r.burstFinished() {
		return 0, io.EOF
	}
	rate, err := r.waitForPositiveRate()
	if err != nil {
		return 0, err
	}
	if limit := chunkLimit(rate, r.maxChunk); len(p) > limit {
		p = p[:limit]
	}

	n, err := r.reader.Read(p)
	if n <= 0 {
		return n, err
	}

	r.bytes.Add(int64(n))
	delay := time.Duration(float64(n) / float64(rate) * float64(time.Second))
	if remaining := r.burstRemaining(); remaining >= 0 && delay > remaining {
		delay = remaining
	}
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return n, r.ctx.Err()
		case <-timer.C:
		}
	}
	return n, err
}

func (r *dynamicRateLimitedReader) waitForPositiveRate() (int64, error) {
	for {
		if r.burstFinished() {
			return 0, io.EOF
		}
		rate := r.Rate()
		if rate > 0 {
			return rate, nil
		}
		wait := 100 * time.Millisecond
		if remaining := r.burstRemaining(); remaining >= 0 && remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-r.ctx.Done():
			timer.Stop()
			return 0, r.ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *dynamicRateLimitedReader) burstFinished() bool {
	return !r.deadline.IsZero() && !time.Now().Before(r.deadline)
}

func (r *dynamicRateLimitedReader) burstRemaining() time.Duration {
	if r.deadline.IsZero() {
		return -1
	}
	remaining := time.Until(r.deadline)
	if remaining < 0 {
		return 0
	}
	return remaining
}

func chunkLimit(rateBytesPerSecond int64, maxChunk int) int {
	if maxChunk <= 0 {
		maxChunk = 32 * 1024
	}
	limit := int(rateBytesPerSecond / 10)
	if limit < 1 {
		limit = 1
	}
	if limit > maxChunk {
		return maxChunk
	}
	return limit
}

func counterDelta(start, end uint64) uint64 {
	if end < start {
		return 0
	}
	return end - start
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (r *Runner) executeWithRetry(ctx context.Context, target config.SlaverTarget, job BackupJob, downloadRateBytesPerSecond int64, burstDuration time.Duration) (BackupResult, error) {
	var lastErr error
	attempts := r.cfg.BackupPolicy.Retries + 1
	for attempt := 1; attempt <= attempts; attempt++ {
		result, err := r.downloadBackup(ctx, target, job, downloadRateBytesPerSecond, burstDuration)
		result.Attempts = attempt
		if err == nil {
			r.metrics.RecordJob(job.Type, "success", result.Bytes, result.Duration)
			return result, nil
		}
		lastErr = err
		r.metrics.RecordFailure(job.Type, failureReason(err))
		r.logger.Warn("backup attempt failed", "job_id", job.ID, "target_id", target.ID, "backup_type", job.Type, "attempt", attempt, "error", err)
		if attempt < attempts {
			backoff := time.Duration(250*(1<<(attempt-1))) * time.Millisecond
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return result, ctx.Err()
			case <-timer.C:
			}
		}
	}
	r.metrics.RecordJob(job.Type, "failure", 0, 0)
	return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Attempts: attempts, DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, lastErr
}

func (r *Runner) downloadBackup(ctx context.Context, target config.SlaverTarget, job BackupJob, downloadRateBytesPerSecond int64, burstDuration time.Duration) (BackupResult, error) {
	start := time.Now()
	requestCtx, cancel := r.downloadContext(ctx)
	defer cancel()

	backupURL, err := buildBackupURL(target.URL, job)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, err
	}

	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, backupURL, nil)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, err
	}
	req.Header.Set("Authorization", "Bearer "+target.BearerToken)
	req.Header.Set("User-Agent", "backuphub/0.1")
	req.Header.Set("X-Request-ID", job.ID)
	req.Header.Set("X-Backup-Job-ID", job.ID)

	resp, err := r.client.Do(req)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Duration: time.Since(start), DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Duration: time.Since(start), DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	hash := sha256.New()
	reader := io.Reader(resp.Body)
	if downloadRateBytesPerSecond > 0 {
		limited := newDynamicRateLimitedReader(requestCtx, resp.Body, downloadRateBytesPerSecond, burstDuration)
		if r.cfg.BackupPolicy.Mode == config.BackupModeTrafficMonitor && r.cfg.BackupPolicy.TrafficMonitor.DynamicAdjust {
			go r.adjustDownloadRate(requestCtx, limited)
		}
		reader = limited
	}
	bytesRead, err := io.Copy(hash, reader)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start), DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, err
	}
	if burstDuration <= 0 && resp.ContentLength >= 0 && resp.ContentLength != bytesRead {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start), DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, fmt.Errorf("content length mismatch: declared=%d actual=%d", resp.ContentLength, bytesRead)
	}
	if burstDuration <= 0 && bytesRead != job.Size {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start), DownloadRateBytesPerSecond: downloadRateBytesPerSecond}, fmt.Errorf("backup size mismatch: expected=%d actual=%d", job.Size, bytesRead)
	}

	return BackupResult{
		JobID:                      job.ID,
		TargetID:                   target.ID,
		BackupType:                 job.Type,
		Seed:                       job.Seed,
		Bytes:                      bytesRead,
		SHA256:                     hex.EncodeToString(hash.Sum(nil)),
		Duration:                   time.Since(start),
		DownloadRateBytesPerSecond: downloadRateBytesPerSecond,
	}, nil
}

func (r *Runner) downloadContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if r.cfg.BackupPolicy.Mode == config.BackupModeTrafficMonitor {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, r.cfg.BackupPolicy.RequestTimeout.Duration)
}

func (r *Runner) adjustDownloadRate(ctx context.Context, limited *dynamicRateLimitedReader) {
	p := r.cfg.BackupPolicy.TrafficMonitor
	for {
		startCounters, err := r.traffic.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Warn("dynamic download sample failed", "error", err)
			if err := sleepContext(ctx, p.CheckInterval.Duration); err != nil {
				return
			}
			continue
		}
		startBackupBytes := limited.Bytes()
		startedAt := time.Now()

		if err := sleepContext(ctx, p.SampleWindow.Duration); err != nil {
			return
		}

		endCounters, err := r.traffic.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.logger.Warn("dynamic download sample failed", "error", err)
			if err := sleepContext(ctx, p.CheckInterval.Duration); err != nil {
				return
			}
			continue
		}
		endBackupBytes := limited.Bytes()

		elapsed := time.Since(startedAt)
		if elapsed <= 0 {
			elapsed = p.SampleWindow.Duration
		}

		totalReceiveRate := float64(counterDelta(startCounters.ReceiveBytes, endCounters.ReceiveBytes)) / elapsed.Seconds()
		backupReceiveRate := float64(maxInt64(0, endBackupBytes-startBackupBytes)) / elapsed.Seconds()
		businessReceiveRate := totalReceiveRate - backupReceiveRate
		if businessReceiveRate < 0 {
			businessReceiveRate = 0
		}

		rule, matched := selectTrafficMonitorDynamicRule(businessReceiveRate, p)
		nextRate := int64(0)
		if matched {
			nextRate = traffic.AdditionalDownloadRateBytesPerSecond(
				traffic.Sample{ReceiveRateBytesPerSecond: businessReceiveRate},
				p.TotalBandwidth.BytesPerSecond,
				rule.AddRatio,
			)
		}
		previousRate := limited.Rate()
		limited.SetRate(nextRate)
		if nextRate != previousRate {
			r.logger.Info(
				"dynamic download rate adjusted",
				"previous_download_rate_bytes_per_second", previousRate,
				"next_download_rate_bytes_per_second", nextRate,
				"total_receive_rate_bytes_per_second", int64(totalReceiveRate),
				"backup_receive_rate_bytes_per_second", int64(backupReceiveRate),
				"business_receive_rate_bytes_per_second", int64(businessReceiveRate),
				"matched_rule", matched,
				"rule_min_control_bandwidth_bytes_per_second", rule.MinControlBandwidth.BytesPerSecond,
				"rule_add_ratio", rule.AddRatio,
			)
		}
	}
}

func (r *Runner) finishJob(targetID string, job BackupJob, result BackupResult, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	state := r.states[targetID]
	if state == nil {
		state = &targetState{}
		r.states[targetID] = state
	}
	if err == nil {
		state.ConsecutiveFailures = 0
		state.UnhealthyUntil = time.Time{}
		state.LastSuccessJobID = job.ID
		if job.Type == BackupTypeFull {
			state.LastFullJobID = job.ID
			state.LastFullAt = time.Now()
		}
		return
	}

	state.ConsecutiveFailures++
	if state.ConsecutiveFailures >= r.cfg.BackupPolicy.UnhealthyAfter {
		state.UnhealthyUntil = time.Now().Add(r.cfg.BackupPolicy.UnhealthyCooldown.Duration)
		r.logger.Warn("slaver marked unhealthy", "target_id", targetID, "unhealthy_until", state.UnhealthyUntil.Format(time.RFC3339))
	}
}

func buildBackupURL(base string, job BackupJob) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/backup"
	q := u.Query()
	q.Set("job_id", job.ID)
	q.Set("backup_type", job.Type)
	q.Set("dataset_id", job.DatasetID)
	q.Set("size", strconv.FormatInt(job.Size, 10))
	q.Set("seed", strconv.FormatInt(job.Seed, 10))
	if job.BaseJobID != "" {
		q.Set("base_job_id", job.BaseJobID)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func failureReason(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "context deadline exceeded"):
		return "timeout"
	case strings.Contains(msg, "unexpected status"):
		return "http_status"
	case strings.Contains(msg, "mismatch"):
		return "integrity"
	default:
		return "transport"
	}
}
