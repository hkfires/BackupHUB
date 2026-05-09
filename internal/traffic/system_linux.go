//go:build linux

package traffic

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func readSystemCounters(ctx context.Context, interfaces map[string]struct{}) (Counters, error) {
	select {
	case <-ctx.Done():
		return Counters{}, ctx.Err()
	default:
	}

	data, err := os.ReadFile("/proc/net/dev")
	if err != nil {
		return Counters{}, err
	}

	var counters Counters
	matched := 0
	for _, line := range strings.Split(string(data), "\n") {
		name, fields, ok := parseProcNetDevLine(line)
		if !ok {
			continue
		}
		if len(interfaces) == 0 && name == "lo" {
			continue
		}
		if !interfaceIncluded(interfaces, name) {
			continue
		}

		rxBytes, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return Counters{}, fmt.Errorf("parse receive bytes for interface %q: %w", name, err)
		}
		txBytes, err := strconv.ParseUint(fields[8], 10, 64)
		if err != nil {
			return Counters{}, fmt.Errorf("parse transmit bytes for interface %q: %w", name, err)
		}
		counters.ReceiveBytes += rxBytes
		counters.TransmitBytes += txBytes
		matched++
	}

	if matched == 0 {
		return Counters{}, fmt.Errorf("no network interfaces matched traffic monitor configuration")
	}
	return counters, nil
}

func parseProcNetDevLine(line string) (string, []string, bool) {
	parts := strings.SplitN(line, ":", 2)
	if len(parts) != 2 {
		return "", nil, false
	}
	name := strings.TrimSpace(parts[0])
	fields := strings.Fields(parts[1])
	if name == "" || len(fields) < 16 {
		return "", nil, false
	}
	return name, fields, true
}
