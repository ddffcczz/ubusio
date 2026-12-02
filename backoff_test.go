package ubusio

import (
	"testing"
	"time"
)

func TestExponentialBackoffRange(t *testing.T) {
	b := ExponentialBackoff(100*time.Millisecond, 800*time.Millisecond)
	want := []time.Duration{100, 200, 400, 800, 800}
	seen := map[time.Duration]bool{}
	for i, w := range want {
		w *= time.Millisecond
		for k := 0; k < 200; k++ {
			d := b(i + 1)
			if d > w || d < w-w/5 {
				t.Fatalf("attempt %d: %v outside [%v, %v]", i+1, d, w-w/5, w)
			}
			seen[d] = true
		}
	}
	if len(seen) < 50 {
		t.Fatalf("only %d distinct delays: no jitter", len(seen))
	}
}
