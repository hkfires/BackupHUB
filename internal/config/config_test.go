package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadMasterAppliesDefaultsAndParsesScalars(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "master.yaml")
	data := []byte(`
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
backup_policy:
  min_interval: 1s
  max_interval: 2s
  full_every: 1h
  incremental_ratio: 1
  full_size_min: 1MiB
  full_size_max: 2MiB
  incremental_size_min: 4KiB
  incremental_size_max: 8KiB
  concurrency: 2
  request_timeout: 30s
metrics:
  enabled: true
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ControllerID != "test-master" {
		t.Fatalf("unexpected controller id %q", cfg.ControllerID)
	}
	if cfg.BackupPolicy.MinInterval.Duration != time.Second {
		t.Fatalf("unexpected min interval %s", cfg.BackupPolicy.MinInterval.Duration)
	}
	if cfg.BackupPolicy.FullSizeMin.Bytes != 1024*1024 {
		t.Fatalf("unexpected full size min %d", cfg.BackupPolicy.FullSizeMin.Bytes)
	}
	if cfg.BackupPolicy.Retries != 2 {
		t.Fatalf("expected default retries=2, got %d", cfg.BackupPolicy.Retries)
	}
	if cfg.Metrics.ListenAddr != "0.0.0.0:39080" {
		t.Fatalf("expected default metrics listen addr, got %q", cfg.Metrics.ListenAddr)
	}
}

func TestLoadMasterPreservesExplicitZeroPolicyValues(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "master.yaml")
	data := []byte(`
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
backup_policy:
  min_interval: 1s
  max_interval: 2s
  full_every: 1h
  incremental_ratio: 0
  full_size_min: 1MiB
  full_size_max: 2MiB
  incremental_size_min: 4KiB
  incremental_size_max: 8KiB
  concurrency: 2
  request_timeout: 30s
  retries: 0
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupPolicy.IncrementalRatio != 0 {
		t.Fatalf("expected explicit incremental_ratio=0, got %f", cfg.BackupPolicy.IncrementalRatio)
	}
	if cfg.BackupPolicy.Retries != 0 {
		t.Fatalf("expected explicit retries=0, got %d", cfg.BackupPolicy.Retries)
	}
}

func TestLoadSlaverRequiresBearerToken(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "slaver.yaml")
	data := []byte(`
node_id: node-a
listen_addr: 127.0.0.1:39081
max_backup_size: 10MiB
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadSlaver(path); err == nil {
		t.Fatal("expected missing bearer_token error")
	}
}

func TestParseSize(t *testing.T) {
	tests := map[string]int64{
		"1":      1,
		"1KB":    1000,
		"1KiB":   1024,
		"1.5MiB": 1572864,
	}
	for raw, want := range tests {
		got, err := ParseSize(raw)
		if err != nil {
			t.Fatalf("ParseSize(%q): %v", raw, err)
		}
		if got != want {
			t.Fatalf("ParseSize(%q)=%d want %d", raw, got, want)
		}
	}
}

func TestSampleConfigsLoad(t *testing.T) {
	root := filepath.Join("..", "..")
	masterConfigs := []string{
		filepath.Join(root, "configs", "master.example.yaml"),
	}
	for _, path := range masterConfigs {
		if _, err := LoadMaster(path); err != nil {
			t.Fatalf("LoadMaster(%q): %v", path, err)
		}
	}

	slaverConfigs := []string{
		filepath.Join(root, "configs", "slaver.example.yaml"),
	}
	for _, path := range slaverConfigs {
		if _, err := LoadSlaver(path); err != nil {
			t.Fatalf("LoadSlaver(%q): %v", path, err)
		}
	}
}
