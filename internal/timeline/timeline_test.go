package timeline

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Redis hashes the first {...} pair's contents if non-empty, otherwise the whole key.
func clusterSlot(key string) uint16 {
	if _, rest, ok := strings.Cut(key, "{"); ok {
		if tag, _, ok := strings.Cut(rest, "}"); ok && tag != "" {
			key = tag
		}
	}
	var crc uint16
	for i := 0; i < len(key); i++ {
		crc ^= uint16(key[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc % 16384
}

func TestClusterSlot(t *testing.T) {
	if got := clusterSlot("123456789"); got != 0x31c3 {
		t.Fatalf("CRC16/XMODEM check = %x, want 31c3", got)
	}
	for _, user := range []int64{0, 1, 2, 42, 123456789, math.MaxInt64} {
		k := keys(user)
		main := "pulsefeed:timeline:" + strconv.FormatInt(user, 10)
		if len(k) != 2 || k[0] != main || k[1] != "{"+main+"}:state" {
			t.Fatalf("unexpected timeline keys for %d: %q", user, k)
		}
		if a, b := clusterSlot(k[0]), clusterSlot(k[1]); a != b {
			t.Errorf("keys %q map to different slots: %d and %d", k, a, b)
		}
	}
}

func TestMerge(t *testing.T) {
	tests := []struct {
		name string
		a, b []int64
		n    int
		want []int64
	}{
		{"empty", nil, nil, 3, nil},
		{"zero limit", []int64{9}, []int64{8}, 0, nil},
		{"only the timeline", []int64{9, 5, 2}, nil, 3, []int64{9, 5, 2}},
		{"only pulled", nil, []int64{8, 4}, 3, []int64{8, 4}},
		{"cut at n", []int64{9, 5, 2}, []int64{8, 4}, 3, []int64{9, 8, 5}},
		{"the same post in both", []int64{9, 8, 5}, []int64{8, 4}, 3, []int64{9, 8, 5}},
		{"deduplicate before trimming", []int64{9, 7, 3}, []int64{9, 7, 5}, 3, []int64{9, 7, 5}},
		{"fewer unique posts than limit", []int64{9, 7}, []int64{9, 7}, 5, []int64{9, 7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := merge(tt.a, tt.b, tt.n); !slices.Equal(got, tt.want) {
				t.Errorf("merge(%v, %v, %d) = %v, want %v", tt.a, tt.b, tt.n, got, tt.want)
			}
		})
	}
}
