package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Value == "" {
			d.Duration = 0
			return nil
		}
		if value.Tag == "!!int" {
			seconds, err := strconv.ParseInt(value.Value, 10, 64)
			if err != nil {
				return err
			}
			d.Duration = time.Duration(seconds) * time.Second
			return nil
		}
		parsed, err := time.ParseDuration(value.Value)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", value.Value, err)
		}
		d.Duration = parsed
		return nil
	default:
		return fmt.Errorf("duration must be a scalar")
	}
}

type Size struct {
	Bytes int64
}

type Rate struct {
	BytesPerSecond int64
}

var sizePattern = regexp.MustCompile(`^\s*([0-9]+(?:\.[0-9]+)?)\s*([a-zA-Z]*)\s*$`)

func (s *Size) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Value == "" {
			s.Bytes = 0
			return nil
		}
		bytes, err := ParseSize(value.Value)
		if err != nil {
			return err
		}
		s.Bytes = bytes
		return nil
	default:
		return fmt.Errorf("size must be a scalar")
	}
}

func ParseSize(raw string) (int64, error) {
	matches := sizePattern.FindStringSubmatch(raw)
	if matches == nil {
		return 0, fmt.Errorf("invalid size %q", raw)
	}

	value, err := strconv.ParseFloat(matches[1], 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q: %w", raw, err)
	}

	unit := strings.ToLower(matches[2])
	multiplier := float64(1)
	switch unit {
	case "", "b":
		multiplier = 1
	case "kb":
		multiplier = 1000
	case "mb":
		multiplier = 1000 * 1000
	case "gb":
		multiplier = 1000 * 1000 * 1000
	case "kib":
		multiplier = 1024
	case "mib":
		multiplier = 1024 * 1024
	case "gib":
		multiplier = 1024 * 1024 * 1024
	default:
		return 0, fmt.Errorf("unsupported size unit %q", matches[2])
	}

	bytes := value * multiplier
	if bytes < 0 || bytes > float64(^uint64(0)>>1) {
		return 0, fmt.Errorf("size %q is out of range", raw)
	}
	return int64(bytes), nil
}

func (r *Rate) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		if value.Value == "" {
			r.BytesPerSecond = 0
			return nil
		}
		bytesPerSecond, err := ParseRate(value.Value)
		if err != nil {
			return err
		}
		r.BytesPerSecond = bytesPerSecond
		return nil
	default:
		return fmt.Errorf("rate must be a scalar")
	}
}

func ParseRate(raw string) (int64, error) {
	matches := sizePattern.FindStringSubmatch(raw)
	if matches == nil {
		return 0, fmt.Errorf("invalid rate %q", raw)
	}

	value, err := strconv.ParseFloat(matches[1], 64)
	if err != nil {
		return 0, fmt.Errorf("invalid rate %q: %w", raw, err)
	}

	unit := matches[2]
	multiplier, isBits, ok := rateUnit(unit)
	if !ok {
		return 0, fmt.Errorf("unsupported rate unit %q", unit)
	}

	bytesPerSecond := value * multiplier
	if isBits {
		bytesPerSecond = bytesPerSecond / 8
	}
	if bytesPerSecond < 0 || bytesPerSecond > float64(^uint64(0)>>1) {
		return 0, fmt.Errorf("rate %q is out of range", raw)
	}
	return int64(bytesPerSecond), nil
}

func rateUnit(unit string) (float64, bool, bool) {
	switch unit {
	case "bps":
		return 1, true, true
	case "Kbps", "kbps":
		return 1000, true, true
	case "Mbps", "mbps":
		return 1000 * 1000, true, true
	case "Gbps", "gbps":
		return 1000 * 1000 * 1000, true, true
	case "Kibps", "kibps":
		return 1024, true, true
	case "Mibps", "mibps":
		return 1024 * 1024, true, true
	case "Gibps", "gibps":
		return 1024 * 1024 * 1024, true, true
	case "Bps":
		return 1, false, true
	case "KBps":
		return 1000, false, true
	case "MBps":
		return 1000 * 1000, false, true
	case "GBps":
		return 1000 * 1000 * 1000, false, true
	case "KiBps":
		return 1024, false, true
	case "MiBps":
		return 1024 * 1024, false, true
	case "GiBps":
		return 1024 * 1024 * 1024, false, true
	default:
		return 0, false, false
	}
}
