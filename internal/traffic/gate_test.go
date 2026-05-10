package traffic

import (
	"context"
	"testing"
	"time"
)

type sequenceReader struct {
	values []Counters
	index  int
}

func (r *sequenceReader) Read(context.Context) (Counters, error) {
	if r.index >= len(r.values) {
		return r.values[len(r.values)-1], nil
	}
	value := r.values[r.index]
	r.index++
	return value, nil
}

func TestSampleBalancedRequiresBidirectionalTrafficAndLowSkew(t *testing.T) {
	tests := map[string]struct {
		sample Sample
		want   bool
	}{
		"idle": {
			sample: Sample{ReceiveRateBytesPerSecond: 0, TransmitRateBytesPerSecond: 0, SkewRatio: 0},
			want:   false,
		},
		"skewed": {
			sample: Sample{ReceiveRateBytesPerSecond: 900, TransmitRateBytesPerSecond: 100, SkewRatio: 0.8},
			want:   false,
		},
		"below minimum": {
			sample: Sample{ReceiveRateBytesPerSecond: 100, TransmitRateBytesPerSecond: 100, SkewRatio: 0},
			want:   false,
		},
		"balanced": {
			sample: Sample{ReceiveRateBytesPerSecond: 1000, TransmitRateBytesPerSecond: 950, SkewRatio: 0.05},
			want:   true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := tt.sample.Balanced(500, 0.2)
			if got != tt.want {
				t.Fatalf("Balanced()=%t want %t", got, tt.want)
			}
		})
	}
}

func TestAdditionalDownloadRateHonorsTotalBandwidth(t *testing.T) {
	tests := map[string]struct {
		receiveRate float64
		addRatio    float64
		want        int64
	}{
		"adds ratio when there is room": {
			receiveRate: 100_000_000 / 8,
			addRatio:    0.3,
			want:        30_000_000 / 8,
		},
		"adds more than current receive rate when ratio is above one": {
			receiveRate: 10_000 / 8,
			addRatio:    2,
			want:        20_000 / 8,
		},
		"caps to remaining bandwidth": {
			receiveRate: 180_000_000 / 8,
			addRatio:    0.3,
			want:        20_000_000 / 8,
		},
		"skips when already at cap": {
			receiveRate: 200_000_000 / 8,
			addRatio:    0.3,
			want:        0,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sample := Sample{ReceiveRateBytesPerSecond: tt.receiveRate}
			got := AdditionalDownloadRateBytesPerSecond(sample, 200_000_000/8, tt.addRatio)
			if got != tt.want {
				t.Fatalf("AdditionalDownloadRateBytesPerSecond()=%d want %d", got, tt.want)
			}
		})
	}
}

func TestMeasureCalculatesRates(t *testing.T) {
	reader := &sequenceReader{values: []Counters{
		{ReceiveBytes: 1000, TransmitBytes: 2000},
		{ReceiveBytes: 2000, TransmitBytes: 3000},
	}}

	sample, err := Measure(context.Background(), reader, time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	if sample.ReceiveRateBytesPerSecond <= 0 {
		t.Fatalf("receive rate=%f want positive", sample.ReceiveRateBytesPerSecond)
	}
	if sample.TransmitRateBytesPerSecond <= 0 {
		t.Fatalf("transmit rate=%f want positive", sample.TransmitRateBytesPerSecond)
	}
}
