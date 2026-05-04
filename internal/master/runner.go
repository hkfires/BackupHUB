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
	"time"

	"backuphub/internal/config"
	"backuphub/internal/metrics"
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
	JobID      string
	TargetID   string
	BackupType string
	Seed       int64
	Bytes      int64
	SHA256     string
	Attempts   int
	Duration   time.Duration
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
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
		states:  states,
	}
}

func (r *Runner) Run(ctx context.Context) error {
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

func (r *Runner) RunOnce(ctx context.Context) (BackupResult, error) {
	target, job, ok := r.nextJob(time.Now())
	if !ok {
		return BackupResult{}, fmt.Errorf("no healthy slaver targets are available")
	}

	start := time.Now()
	result, err := r.executeWithRetry(ctx, target, job)
	result.Duration = time.Since(start)
	r.finishJob(target.ID, job, result, err)
	if err != nil {
		return result, err
	}

	r.logger.Info("backup job completed", "job_id", result.JobID, "target_id", result.TargetID, "backup_type", result.BackupType, "bytes", result.Bytes, "sha256", result.SHA256, "attempts", result.Attempts, "duration_ms", result.Duration.Milliseconds())
	return result, nil
}

func (r *Runner) RunOnceForTarget(ctx context.Context, targetID string) (BackupResult, error) {
	target, job, ok := r.nextJobForTarget(targetID, time.Now())
	if !ok {
		return BackupResult{}, fmt.Errorf("no healthy slaver target %q is available", targetID)
	}

	start := time.Now()
	result, err := r.executeWithRetry(ctx, target, job)
	result.Duration = time.Since(start)
	r.finishJob(target.ID, job, result, err)
	if err != nil {
		return result, err
	}

	r.logger.Info("backup job completed", "job_id", result.JobID, "target_id", result.TargetID, "backup_type", result.BackupType, "bytes", result.Bytes, "sha256", result.SHA256, "attempts", result.Attempts, "duration_ms", result.Duration.Milliseconds())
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

func randomRange(rng *rand.Rand, min, max int64) int64 {
	if max <= min {
		return min
	}
	return min + rng.Int63n(max-min+1)
}

func (r *Runner) executeWithRetry(ctx context.Context, target config.SlaverTarget, job BackupJob) (BackupResult, error) {
	var lastErr error
	attempts := r.cfg.BackupPolicy.Retries + 1
	for attempt := 1; attempt <= attempts; attempt++ {
		result, err := r.downloadBackup(ctx, target, job)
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
	return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Attempts: attempts}, lastErr
}

func (r *Runner) downloadBackup(ctx context.Context, target config.SlaverTarget, job BackupJob) (BackupResult, error) {
	start := time.Now()
	requestCtx, cancel := context.WithTimeout(ctx, r.cfg.BackupPolicy.RequestTimeout.Duration)
	defer cancel()

	backupURL, err := buildBackupURL(target.URL, job)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed}, err
	}

	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, backupURL, nil)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed}, err
	}
	req.Header.Set("Authorization", "Bearer "+target.BearerToken)
	req.Header.Set("User-Agent", "backuphub/0.1")
	req.Header.Set("X-Request-ID", job.ID)
	req.Header.Set("X-Backup-Job-ID", job.ID)

	resp, err := r.client.Do(req)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Duration: time.Since(start)}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Duration: time.Since(start)}, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	hash := sha256.New()
	bytesRead, err := io.Copy(hash, resp.Body)
	if err != nil {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start)}, err
	}
	if resp.ContentLength >= 0 && resp.ContentLength != bytesRead {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start)}, fmt.Errorf("content length mismatch: declared=%d actual=%d", resp.ContentLength, bytesRead)
	}
	if bytesRead != job.Size {
		return BackupResult{JobID: job.ID, TargetID: target.ID, BackupType: job.Type, Seed: job.Seed, Bytes: bytesRead, Duration: time.Since(start)}, fmt.Errorf("backup size mismatch: expected=%d actual=%d", job.Size, bytesRead)
	}

	return BackupResult{
		JobID:      job.ID,
		TargetID:   target.ID,
		BackupType: job.Type,
		Seed:       job.Seed,
		Bytes:      bytesRead,
		SHA256:     hex.EncodeToString(hash.Sum(nil)),
		Duration:   time.Since(start),
	}, nil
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
