//go:build windows

package traffic

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
)

type windowsAdapterStat struct {
	Name          string `json:"Name"`
	ReceivedBytes uint64 `json:"ReceivedBytes"`
	SentBytes     uint64 `json:"SentBytes"`
}

func readSystemCounters(ctx context.Context, interfaces map[string]struct{}) (Counters, error) {
	shell, args := powershellCommand()
	args = append(args, "Get-NetAdapterStatistics | Select-Object -Property Name,ReceivedBytes,SentBytes | ConvertTo-Json -Compress")

	out, err := exec.CommandContext(ctx, shell, args...).Output()
	if err != nil {
		return Counters{}, err
	}

	stats, err := parseWindowsAdapterStats(out)
	if err != nil {
		return Counters{}, err
	}

	var counters Counters
	matched := 0
	for _, stat := range stats {
		if !interfaceIncluded(interfaces, stat.Name) {
			continue
		}
		counters.ReceiveBytes += stat.ReceivedBytes
		counters.TransmitBytes += stat.SentBytes
		matched++
	}
	if matched == 0 {
		return Counters{}, fmt.Errorf("no network interfaces matched traffic monitor configuration")
	}
	return counters, nil
}

func powershellCommand() (string, []string) {
	if _, err := exec.LookPath("pwsh"); err == nil {
		return "pwsh", []string{"-NoProfile", "-Command"}
	}
	return "powershell.exe", []string{"-NoProfile", "-Command"}
}

func parseWindowsAdapterStats(data []byte) ([]windowsAdapterStat, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return nil, fmt.Errorf("no network adapter statistics returned")
	}

	if data[0] == '[' {
		var stats []windowsAdapterStat
		if err := json.Unmarshal(data, &stats); err != nil {
			return nil, err
		}
		return stats, nil
	}

	var stat windowsAdapterStat
	if err := json.Unmarshal(data, &stat); err != nil {
		return nil, err
	}
	return []windowsAdapterStat{stat}, nil
}
