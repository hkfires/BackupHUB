package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type Registry struct {
	role string

	mu            sync.Mutex
	jobs          map[key]uint64
	bytes         map[key]uint64
	failures      map[key]uint64
	durationSum   map[key]float64
	durationCount map[key]uint64
}

type key struct {
	BackupType string
	Status     string
	Reason     string
}

func NewRegistry(role string) *Registry {
	return &Registry{
		role:          role,
		jobs:          map[key]uint64{},
		bytes:         map[key]uint64{},
		failures:      map[key]uint64{},
		durationSum:   map[key]float64{},
		durationCount: map[key]uint64{},
	}
}

func (r *Registry) RecordJob(backupType, status string, byteCount int64, duration time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	k := key{BackupType: backupType, Status: status}
	r.jobs[k]++
	if byteCount > 0 {
		r.bytes[k] += uint64(byteCount)
	}
	r.durationSum[k] += duration.Seconds()
	r.durationCount[k]++
}

func (r *Registry) RecordFailure(backupType, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures[key{BackupType: backupType, Reason: reason}]++
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(r.Text()))
	})
}

func (r *Registry) Text() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var b strings.Builder
	b.WriteString("# HELP backup_jobs_total Total backup jobs by role, type and status.\n")
	b.WriteString("# TYPE backup_jobs_total counter\n")
	for _, k := range sortedKeys(r.jobs) {
		fmt.Fprintf(&b, "backup_jobs_total{role=%q,backup_type=%q,status=%q} %d\n", r.role, k.BackupType, k.Status, r.jobs[k])
	}

	b.WriteString("# HELP backup_bytes_total Total backup bytes by role, type and status.\n")
	b.WriteString("# TYPE backup_bytes_total counter\n")
	for _, k := range sortedKeys(r.bytes) {
		fmt.Fprintf(&b, "backup_bytes_total{role=%q,backup_type=%q,status=%q} %d\n", r.role, k.BackupType, k.Status, r.bytes[k])
	}

	b.WriteString("# HELP backup_duration_seconds Backup job duration by role, type and status.\n")
	b.WriteString("# TYPE backup_duration_seconds summary\n")
	for _, k := range sortedKeys(r.durationSum) {
		fmt.Fprintf(&b, "backup_duration_seconds_sum{role=%q,backup_type=%q,status=%q} %.6f\n", r.role, k.BackupType, k.Status, r.durationSum[k])
		fmt.Fprintf(&b, "backup_duration_seconds_count{role=%q,backup_type=%q,status=%q} %d\n", r.role, k.BackupType, k.Status, r.durationCount[k])
	}

	b.WriteString("# HELP backup_failures_total Total backup failures by role, type and reason.\n")
	b.WriteString("# TYPE backup_failures_total counter\n")
	for _, k := range sortedKeys(r.failures) {
		fmt.Fprintf(&b, "backup_failures_total{role=%q,backup_type=%q,reason=%q} %d\n", r.role, k.BackupType, k.Reason, r.failures[k])
	}
	return b.String()
}

func sortedKeys[V any](m map[key]V) []key {
	keys := make([]key, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].BackupType != keys[j].BackupType {
			return keys[i].BackupType < keys[j].BackupType
		}
		if keys[i].Status != keys[j].Status {
			return keys[i].Status < keys[j].Status
		}
		return keys[i].Reason < keys[j].Reason
	})
	return keys
}
