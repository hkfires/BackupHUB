package slaver

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"backuphub/internal/config"
	"backuphub/internal/metrics"
	"backuphub/internal/payload"
)

type Server struct {
	cfg     config.SlaverConfig
	logger  *slog.Logger
	metrics *metrics.Registry
	server  *http.Server
}

func NewServer(cfg config.SlaverConfig, logger *slog.Logger) *Server {
	registry := metrics.NewRegistry("slaver")
	return &Server{
		cfg:     cfg,
		logger:  logger.With("role", "slaver", "node_id", cfg.NodeID),
		metrics: registry,
	}
}

func NewHandler(cfg config.SlaverConfig, logger *slog.Logger, registry *metrics.Registry) http.Handler {
	s := &Server{cfg: cfg, logger: logger.With("role", "slaver", "node_id", cfg.NodeID), metrics: registry}
	return s.routes()
}

func (s *Server) Run(ctx context.Context) error {
	s.server = &http.Server{
		Addr:              s.cfg.ListenAddr,
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	listener, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.logger.Info("slaver listening", "addr", listener.Addr().String())

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.server.Serve(listener)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.server.Shutdown(shutdownCtx); err != nil {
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

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	if s.cfg.Metrics.Enabled {
		mux.Handle("/metrics", s.metrics.Handler())
	}
	mux.HandleFunc("/v1/backup", s.handleBackup)
	mux.HandleFunc("/v1/restore", s.handleRestore)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"node_id": s.cfg.NodeID,
	})
}

func (s *Server) handleBackup(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if !s.authorized(w, r) {
		return
	}

	q := r.URL.Query()
	jobID := q.Get("job_id")
	backupType := q.Get("backup_type")
	datasetID := q.Get("dataset_id")
	baseJobID := q.Get("base_job_id")
	size, err := parsePositiveInt64(q.Get("size"), "size")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	seed, err := parseInt64(q.Get("seed"), "seed")
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if jobID == "" || datasetID == "" {
		writeError(w, http.StatusBadRequest, "job_id and dataset_id are required")
		return
	}
	if backupType != "full" && backupType != "incremental" {
		writeError(w, http.StatusBadRequest, "backup_type must be full or incremental")
		return
	}
	if backupType == "incremental" && baseJobID == "" {
		writeError(w, http.StatusBadRequest, "base_job_id is required for incremental backups")
		return
	}
	if size > s.cfg.MaxBackupSize.Bytes {
		writeError(w, http.StatusRequestEntityTooLarge, "backup size exceeds max_backup_size")
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("X-Backup-Job-ID", jobID)
	w.Header().Set("X-Backup-Type", backupType)
	w.Header().Set("X-Dataset-ID", datasetID)
	w.WriteHeader(http.StatusOK)

	written, copyErr := io.Copy(w, payload.NewReader(seed, size))
	status := "success"
	if copyErr != nil {
		status = "failure"
		s.metrics.RecordFailure(backupType, "stream_write")
	}
	s.metrics.RecordJob(backupType, status, written, time.Since(start))

	if copyErr != nil {
		s.logger.Warn("backup stream failed", "job_id", jobID, "backup_type", backupType, "dataset_id", datasetID, "bytes_written", written, "error", copyErr)
		return
	}
	s.logger.Info("backup stream completed", "job_id", jobID, "backup_type", backupType, "dataset_id", datasetID, "bytes_written", written, "duration_ms", time.Since(start).Milliseconds())
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if !s.authorized(w, r) {
		return
	}

	jobID := r.Header.Get("X-Backup-Job-ID")
	backupType := r.Header.Get("X-Backup-Type")
	if backupType == "" {
		backupType = "restore"
	}

	limited := http.MaxBytesReader(w, r.Body, s.cfg.MaxBackupSize.Bytes)
	defer limited.Close()

	hash := sha256.New()
	bytesRead, err := io.Copy(hash, limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			s.metrics.RecordFailure(backupType, "too_large")
			writeError(w, http.StatusRequestEntityTooLarge, "restore size exceeds max_backup_size")
			return
		}
		s.metrics.RecordFailure(backupType, "read_body")
		writeError(w, http.StatusBadRequest, "failed to read restore body")
		return
	}

	result := map[string]any{
		"job_id":         jobID,
		"bytes_received": bytesRead,
		"sha256":         hex.EncodeToString(hash.Sum(nil)),
		"duration_ms":    time.Since(start).Milliseconds(),
		"status":         "success",
	}
	s.metrics.RecordJob(backupType, "success", bytesRead, time.Since(start))
	s.logger.Info("restore stream received", "job_id", jobID, "backup_type", backupType, "bytes_received", bytesRead, "duration_ms", time.Since(start).Milliseconds())
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) authorized(w http.ResponseWriter, r *http.Request) bool {
	got := r.Header.Get("Authorization")
	want := "Bearer " + s.cfg.BearerToken
	if subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1 {
		return true
	}
	writeError(w, http.StatusUnauthorized, "unauthorized")
	return false
}

func parsePositiveInt64(raw, name string) (int64, error) {
	v, err := parseInt64(raw, name)
	if err != nil {
		return 0, err
	}
	if v <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return v, nil
}

func parseInt64(raw, name string) (int64, error) {
	if raw == "" {
		return 0, fmt.Errorf("%s is required", name)
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	return v, nil
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
