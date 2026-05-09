package traffic

import (
	"context"
	"fmt"
	"math"
	"time"
)

type Counters struct {
	ReceiveBytes  uint64
	TransmitBytes uint64
}

type Reader interface {
	Read(context.Context) (Counters, error)
}

type Sample struct {
	ReceiveRateBytesPerSecond  float64
	TransmitRateBytesPerSecond float64
	TotalRateBytesPerSecond    float64
	SkewRatio                  float64
	Elapsed                    time.Duration
}

func Measure(ctx context.Context, reader Reader, window time.Duration) (Sample, error) {
	if reader == nil {
		return Sample{}, fmt.Errorf("traffic reader is nil")
	}
	if window <= 0 {
		return Sample{}, fmt.Errorf("traffic sample window must be positive")
	}

	startedAt := time.Now()
	start, err := reader.Read(ctx)
	if err != nil {
		return Sample{}, err
	}

	timer := time.NewTimer(window)
	select {
	case <-ctx.Done():
		timer.Stop()
		return Sample{}, ctx.Err()
	case <-timer.C:
	}

	end, err := reader.Read(ctx)
	if err != nil {
		return Sample{}, err
	}

	elapsed := time.Since(startedAt)
	if elapsed <= 0 {
		elapsed = window
	}

	rxRate := float64(counterDelta(start.ReceiveBytes, end.ReceiveBytes)) / elapsed.Seconds()
	txRate := float64(counterDelta(start.TransmitBytes, end.TransmitBytes)) / elapsed.Seconds()
	totalRate := rxRate + txRate
	maxRate := math.Max(rxRate, txRate)
	skew := 1.0
	if maxRate > 0 {
		skew = math.Abs(rxRate-txRate) / maxRate
	}

	return Sample{
		ReceiveRateBytesPerSecond:  rxRate,
		TransmitRateBytesPerSecond: txRate,
		TotalRateBytesPerSecond:    totalRate,
		SkewRatio:                  skew,
		Elapsed:                    elapsed,
	}, nil
}

func (s Sample) Balanced(minControlRateBytesPerSecond int64, maxSkewRatio float64) bool {
	if s.ReceiveRateBytesPerSecond < float64(minControlRateBytesPerSecond) {
		return false
	}
	if s.TransmitRateBytesPerSecond < float64(minControlRateBytesPerSecond) {
		return false
	}
	return s.SkewRatio <= maxSkewRatio
}

func AdditionalDownloadRateBytesPerSecond(sample Sample, totalBandwidthBytesPerSecond int64, addRatio float64) int64 {
	if totalBandwidthBytesPerSecond <= 0 || addRatio <= 0 {
		return 0
	}
	if sample.ReceiveRateBytesPerSecond >= float64(totalBandwidthBytesPerSecond) {
		return 0
	}

	desired := sample.ReceiveRateBytesPerSecond * addRatio
	remaining := float64(totalBandwidthBytesPerSecond) - sample.ReceiveRateBytesPerSecond
	if desired > remaining {
		desired = remaining
	}
	if desired <= 0 {
		return 0
	}
	return int64(desired)
}

func counterDelta(start, end uint64) uint64 {
	if end < start {
		return 0
	}
	return end - start
}
