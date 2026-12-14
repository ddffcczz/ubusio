package ubusio

import (
	"testing"
	"time"
)

func TestStaleSequenceQuarantine(t *testing.T) {
	s := newSession(&Conn{}, nil)
	r, err := s.newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	seq := r.seq
	s.removeRequest(r, false)
	s.mu.Lock()
	busy := s.busy(seq)
	s.mu.Unlock()
	if !busy {
		t.Fatal("abandoned sequence number reusable at once")
	}
	r2, _ := s.newRequest(peerIs(0), nil, time.Time{})
	s.removeRequest(r2, true)
	s.mu.Lock()
	busy = s.busy(r2.seq)
	s.mu.Unlock()
	if busy {
		t.Fatal("completed sequence number quarantined")
	}
}
