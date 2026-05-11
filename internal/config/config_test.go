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
	if cfg.BackupPolicy.Mode != BackupModeInterval {
		t.Fatalf("unexpected backup mode %q", cfg.BackupPolicy.Mode)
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

func TestLoadMasterAppliesTrafficMonitorDefaults(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	monitor := cfg.BackupPolicy.TrafficMonitor
	if cfg.BackupPolicy.Mode != BackupModeTrafficMonitor {
		t.Fatalf("mode=%q want %q", cfg.BackupPolicy.Mode, BackupModeTrafficMonitor)
	}
	if monitor.SampleWindow.Duration != 3*time.Second {
		t.Fatalf("sample window=%s want 3s", monitor.SampleWindow.Duration)
	}
	if monitor.CheckInterval.Duration != time.Second {
		t.Fatalf("check interval=%s want 1s", monitor.CheckInterval.Duration)
	}
	if monitor.MaxSkewRatio != 0.15 {
		t.Fatalf("max skew ratio=%f want 0.15", monitor.MaxSkewRatio)
	}
	if monitor.TotalBandwidth.BytesPerSecond != 25*1000*1000 {
		t.Fatalf("total bandwidth=%d want 25000000", monitor.TotalBandwidth.BytesPerSecond)
	}
	if len(monitor.Rules) != 1 {
		t.Fatalf("rules length=%d want 1", len(monitor.Rules))
	}
	if !monitor.DynamicAdjust {
		t.Fatal("expected default dynamic adjust to be enabled")
	}
	if monitor.BurstDuration.Duration != 30*time.Second {
		t.Fatalf("burst duration=%s want 30s", monitor.BurstDuration.Duration)
	}
	if monitor.Cooldown.Duration != 30*time.Second {
		t.Fatalf("cooldown=%s want 30s", monitor.Cooldown.Duration)
	}
}

func TestLoadMasterParsesTrafficMonitorRules(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
      - min_control_bandwidth: 5Mbps
        add_ratio: 1
      - min_control_bandwidth: 50Mbps
        add_ratio: 0.3
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	rules := cfg.BackupPolicy.TrafficMonitor.Rules
	if len(rules) != 3 {
		t.Fatalf("rules length=%d want 3", len(rules))
	}
	if rules[0].MinControlBandwidth.BytesPerSecond != 1250 {
		t.Fatalf("low rule threshold=%d want 1250", rules[0].MinControlBandwidth.BytesPerSecond)
	}
	if rules[0].AddRatio != 2 {
		t.Fatalf("low rule add ratio=%f want 2", rules[0].AddRatio)
	}
	if rules[1].MinControlBandwidth.BytesPerSecond != 625000 {
		t.Fatalf("middle rule threshold=%d want 625000", rules[1].MinControlBandwidth.BytesPerSecond)
	}
	if rules[2].MinControlBandwidth.BytesPerSecond != 6250000 {
		t.Fatalf("high rule threshold=%d want 6250000", rules[2].MinControlBandwidth.BytesPerSecond)
	}
}

func TestLoadMasterRejectsInvalidTrafficMonitor(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    max_skew_ratio: 2
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadMaster(path); err == nil {
		t.Fatal("expected invalid traffic monitor error")
	}
}

func TestLoadMasterRejectsTrafficMonitorWithoutRules(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadMaster(path); err == nil {
		t.Fatal("expected missing traffic monitor rules error")
	}
}

func TestLoadMasterRejectsDuplicateTrafficMonitorRuleThresholds(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
      - min_control_bandwidth: 10Kbps
        add_ratio: 1
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadMaster(path); err == nil {
		t.Fatal("expected duplicate traffic monitor rule threshold error")
	}
}

func TestLoadMasterPreservesExplicitZeroTrafficMonitorCooldown(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
    cooldown: 0s
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupPolicy.TrafficMonitor.Cooldown.Duration != 0 {
		t.Fatalf("cooldown=%s want 0s", cfg.BackupPolicy.TrafficMonitor.Cooldown.Duration)
	}
}

func TestLoadMasterPreservesExplicitFalseTrafficMonitorDynamicAdjust(t *testing.T) {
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
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
    dynamic_adjust: false
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BackupPolicy.TrafficMonitor.DynamicAdjust {
		t.Fatal("expected dynamic_adjust=false to be preserved")
	}
}

func TestLoadMasterRejectsUnknownFields(t *testing.T) {
	tests := map[string]string{
		"top-level": `
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
unexpected: true
`,
		"backup-policy": `
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
backup_policy:
  unexpected: true
`,
		"traffic-monitor": `
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
backup_policy:
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
    unexpected: true
`,
		"traffic-monitor-rule": `
controller_id: test-master
slavers:
  - id: node-a
    url: http://127.0.0.1:39081
    bearer_token: token-a
    dataset_id: dataset-a
backup_policy:
  mode: traffic_monitor
  traffic_monitor:
    total_bandwidth: 200Mbps
    rules:
      - min_control_bandwidth: 10Kbps
        add_ratio: 2
        unexpected: true
`,
	}

	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "master.yaml")
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadMaster(path); err == nil {
				t.Fatal("expected unknown field error")
			}
		})
	}
}

func TestLoadSlaverRejectsUnknownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "slaver.yaml")
	data := []byte(`
node_id: node-a
listen_addr: 127.0.0.1:39081
bearer_token: secret
max_backup_size: 10MiB
unexpected: true
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadSlaver(path); err == nil {
		t.Fatal("expected unknown field error")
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

func TestParseRate(t *testing.T) {
	tests := map[string]int64{
		"200Mbps": 25_000_000,
		"200mbps": 25_000_000,
		"30Mbps":  3_750_000,
		"1MBps":   1_000_000,
		"1MiBps":  1024 * 1024,
	}
	for raw, want := range tests {
		got, err := ParseRate(raw)
		if err != nil {
			t.Fatalf("ParseRate(%q): %v", raw, err)
		}
		if got != want {
			t.Fatalf("ParseRate(%q)=%d want %d", raw, got, want)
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
