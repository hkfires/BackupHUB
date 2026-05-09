package traffic

import (
	"context"
	"strings"
)

type SystemReader struct {
	interfaces map[string]struct{}
}

func NewSystemReader(interfaceNames []string) *SystemReader {
	interfaces := make(map[string]struct{}, len(interfaceNames))
	for _, name := range interfaceNames {
		name = normalizeInterfaceName(name)
		if name != "" {
			interfaces[name] = struct{}{}
		}
	}
	return &SystemReader{interfaces: interfaces}
}

func (r *SystemReader) Read(ctx context.Context) (Counters, error) {
	return readSystemCounters(ctx, r.interfaces)
}

func normalizeInterfaceName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func interfaceIncluded(interfaces map[string]struct{}, name string) bool {
	if len(interfaces) == 0 {
		return true
	}
	_, ok := interfaces[normalizeInterfaceName(name)]
	return ok
}
