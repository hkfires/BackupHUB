package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type MasterConfig struct {
	ControllerID string         `yaml:"controller_id"`
	Slavers      []SlaverTarget `yaml:"slavers"`
	BackupPolicy BackupPolicy   `yaml:"backup_policy"`
	Metrics      MetricsConfig  `yaml:"metrics"`
}

type SlaverTarget struct {
	ID          string `yaml:"id"`
	URL         string `yaml:"url"`
	BearerToken string `yaml:"bearer_token"`
	DatasetID   string `yaml:"dataset_id"`
}

type BackupPolicy struct {
	MinInterval        Duration `yaml:"min_interval"`
	MaxInterval        Duration `yaml:"max_interval"`
	FullEvery          Duration `yaml:"full_every"`
	IncrementalRatio   float64  `yaml:"incremental_ratio"`
	FullSizeMin        Size     `yaml:"full_size_min"`
	FullSizeMax        Size     `yaml:"full_size_max"`
	IncrementalSizeMin Size     `yaml:"incremental_size_min"`
	IncrementalSizeMax Size     `yaml:"incremental_size_max"`
	Concurrency        int      `yaml:"concurrency"`
	RequestTimeout     Duration `yaml:"request_timeout"`
	Retries            int      `yaml:"retries"`
	UnhealthyAfter     int      `yaml:"unhealthy_after"`
	UnhealthyCooldown  Duration `yaml:"unhealthy_cooldown"`

	incrementalRatioSet bool
	retriesSet          bool
}

type SlaverConfig struct {
	NodeID        string        `yaml:"node_id"`
	ListenAddr    string        `yaml:"listen_addr"`
	BearerToken   string        `yaml:"bearer_token"`
	MaxBackupSize Size          `yaml:"max_backup_size"`
	Metrics       MetricsConfig `yaml:"metrics"`
}

type MetricsConfig struct {
	Enabled    bool   `yaml:"enabled"`
	ListenAddr string `yaml:"listen_addr"`
}

func (p *BackupPolicy) UnmarshalYAML(value *yaml.Node) error {
	type backupPolicy BackupPolicy
	var raw backupPolicy
	if err := value.Decode(&raw); err != nil {
		return err
	}

	*p = BackupPolicy(raw)
	p.incrementalRatioSet = yamlMappingHasKey(value, "incremental_ratio")
	p.retriesSet = yamlMappingHasKey(value, "retries")
	return nil
}

func yamlMappingHasKey(value *yaml.Node, key string) bool {
	if value.Kind != yaml.MappingNode {
		return false
	}
	for i := 0; i+1 < len(value.Content); i += 2 {
		if value.Content[i].Value == key {
			return true
		}
	}
	return false
}

func LoadMaster(path string) (MasterConfig, error) {
	var cfg MasterConfig
	if err := loadYAML(path, &cfg); err != nil {
		return cfg, err
	}
	cfg.ApplyDefaults()
	return cfg, cfg.Validate()
}

func LoadSlaver(path string) (SlaverConfig, error) {
	var cfg SlaverConfig
	if err := loadYAML(path, &cfg); err != nil {
		return cfg, err
	}
	cfg.ApplyDefaults()
	return cfg, cfg.Validate()
}

func loadYAML(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config %q: %w", path, err)
	}
	if err := yaml.Unmarshal(data, out); err != nil {
		return fmt.Errorf("parse config %q: %w", path, err)
	}
	return nil
}

func (c *MasterConfig) ApplyDefaults() {
	if c.ControllerID == "" {
		c.ControllerID = "backuphub-master"
	}
	p := &c.BackupPolicy
	if p.MinInterval.Duration == 0 {
		p.MinInterval.Duration = 30 * time.Second
	}
	if p.MaxInterval.Duration == 0 {
		p.MaxInterval.Duration = 5 * time.Minute
	}
	if p.FullEvery.Duration == 0 {
		p.FullEvery.Duration = 24 * time.Hour
	}
	if !p.incrementalRatioSet {
		p.IncrementalRatio = 0.8
	}
	if p.FullSizeMin.Bytes == 0 {
		p.FullSizeMin.Bytes = 64 * 1024 * 1024
	}
	if p.FullSizeMax.Bytes == 0 {
		p.FullSizeMax.Bytes = 256 * 1024 * 1024
	}
	if p.IncrementalSizeMin.Bytes == 0 {
		p.IncrementalSizeMin.Bytes = 4 * 1024 * 1024
	}
	if p.IncrementalSizeMax.Bytes == 0 {
		p.IncrementalSizeMax.Bytes = 32 * 1024 * 1024
	}
	if p.Concurrency == 0 {
		p.Concurrency = 1
	}
	if p.RequestTimeout.Duration == 0 {
		p.RequestTimeout.Duration = 2 * time.Minute
	}
	if !p.retriesSet {
		p.Retries = 2
	}
	if p.UnhealthyAfter == 0 {
		p.UnhealthyAfter = 3
	}
	if p.UnhealthyCooldown.Duration == 0 {
		p.UnhealthyCooldown.Duration = time.Minute
	}
	if c.Metrics.Enabled && c.Metrics.ListenAddr == "" {
		c.Metrics.ListenAddr = "0.0.0.0:39080"
	}
}

func (c MasterConfig) Validate() error {
	if c.ControllerID == "" {
		return fmt.Errorf("controller_id is required")
	}
	if len(c.Slavers) == 0 {
		return fmt.Errorf("at least one slaver is required")
	}
	seen := map[string]struct{}{}
	for i, target := range c.Slavers {
		if target.ID == "" {
			return fmt.Errorf("slavers[%d].id is required", i)
		}
		if _, ok := seen[target.ID]; ok {
			return fmt.Errorf("duplicate slaver id %q", target.ID)
		}
		seen[target.ID] = struct{}{}
		if target.URL == "" {
			return fmt.Errorf("slavers[%d].url is required", i)
		}
		u, err := url.Parse(target.URL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("slavers[%d].url must be an absolute http URL", i)
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("slavers[%d].url must use http or https", i)
		}
		if target.BearerToken == "" {
			return fmt.Errorf("slavers[%d].bearer_token is required", i)
		}
		if target.DatasetID == "" {
			return fmt.Errorf("slavers[%d].dataset_id is required", i)
		}
	}
	if err := c.BackupPolicy.Validate(); err != nil {
		return err
	}
	if c.Metrics.Enabled {
		if _, err := net.ResolveTCPAddr("tcp", c.Metrics.ListenAddr); err != nil {
			return fmt.Errorf("metrics.listen_addr must be a valid TCP address: %w", err)
		}
	}
	return nil
}

func (p BackupPolicy) Validate() error {
	if p.MinInterval.Duration <= 0 {
		return fmt.Errorf("backup_policy.min_interval must be positive")
	}
	if p.MaxInterval.Duration < p.MinInterval.Duration {
		return fmt.Errorf("backup_policy.max_interval must be >= min_interval")
	}
	if p.FullEvery.Duration <= 0 {
		return fmt.Errorf("backup_policy.full_every must be positive")
	}
	if p.IncrementalRatio < 0 || p.IncrementalRatio > 1 {
		return fmt.Errorf("backup_policy.incremental_ratio must be between 0 and 1")
	}
	if p.FullSizeMin.Bytes <= 0 || p.FullSizeMax.Bytes < p.FullSizeMin.Bytes {
		return fmt.Errorf("backup_policy full size range is invalid")
	}
	if p.IncrementalSizeMin.Bytes <= 0 || p.IncrementalSizeMax.Bytes < p.IncrementalSizeMin.Bytes {
		return fmt.Errorf("backup_policy incremental size range is invalid")
	}
	if p.Concurrency <= 0 {
		return fmt.Errorf("backup_policy.concurrency must be positive")
	}
	if p.RequestTimeout.Duration <= 0 {
		return fmt.Errorf("backup_policy.request_timeout must be positive")
	}
	if p.Retries < 0 {
		return fmt.Errorf("backup_policy.retries must be non-negative")
	}
	if p.UnhealthyAfter <= 0 {
		return fmt.Errorf("backup_policy.unhealthy_after must be positive")
	}
	if p.UnhealthyCooldown.Duration <= 0 {
		return fmt.Errorf("backup_policy.unhealthy_cooldown must be positive")
	}
	return nil
}

func (c *SlaverConfig) ApplyDefaults() {
	if c.NodeID == "" {
		c.NodeID = "backuphub-slaver"
	}
	if c.ListenAddr == "" {
		c.ListenAddr = "127.0.0.1:39081"
	}
	if c.MaxBackupSize.Bytes == 0 {
		c.MaxBackupSize.Bytes = 512 * 1024 * 1024
	}
}

func (c SlaverConfig) Validate() error {
	if c.NodeID == "" {
		return fmt.Errorf("node_id is required")
	}
	if c.ListenAddr == "" {
		return fmt.Errorf("listen_addr is required")
	}
	if c.BearerToken == "" {
		return fmt.Errorf("bearer_token is required")
	}
	if c.MaxBackupSize.Bytes <= 0 {
		return fmt.Errorf("max_backup_size must be positive")
	}
	return nil
}
