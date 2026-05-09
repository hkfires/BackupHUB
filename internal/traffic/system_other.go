//go:build !linux && !windows

package traffic

import (
	"context"
	"fmt"
)

func readSystemCounters(context.Context, map[string]struct{}) (Counters, error) {
	return Counters{}, fmt.Errorf("traffic trigger is not supported on this operating system")
}
