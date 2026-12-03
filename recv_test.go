package ubusio

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"testing"
)

// skb is the data of one send, as a Linux stream socket queues it.
type skb struct {
	data []byte
	fd   *os.File
}

// skbQueue receives like a Linux unix stream socket: one receive takes
// queued data up to the size asked for, and ends after data that carries
// a descriptor.
type skbQueue struct {
	q   []skb
	rng *rand.Rand // if set, receives return less than asked for
}

func (s *skbQueue) recv(p []byte) (n int, fd *os.File, lost bool, err error) {
	if s.rng != nil {
		p = p[:1+s.rng.IntN(len(p))]
	}
	for n < len(p) && len(s.q) > 0 {
		k := &s.q[0]
		c := copy(p[n:], k.data)
		n += c
		k.data = k.data[c:]
		got := k.fd
		k.fd = nil
		if len(k.data) == 0 {
			s.q = s.q[1:]
		}
		if got != nil {
			return n, got, false, nil
		}
	}
	if n == 0 {
		return 0, nil, false, io.EOF
	}
	return n, nil, false, nil
}

func (s *skbQueue) Read(p []byte) (int, error) {
	n, fd, _, err := s.recv(p)
	if fd != nil {
		fd.Close() // a plain read receives no descriptors
	}
	return n, err
}

func (s *skbQueue) source() *bufferedSource { return &bufferedSource{recv: s.recv, rest: s} }

func bodyFrame(t testing.TB, seq uint16, size int) []byte {
	t.Helper()
	m := newMsg(msgStatus, seq, 7)
	m.str(attrMethod, string(bytes.Repeat([]byte{'a' + byte(seq%26)}, size)))
	f, err := m.finish(DefaultMaxMessageSize)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func tempFile(t testing.TB) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "fd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

// Random streams of messages, some with a descriptor, some sent in
// several pieces, received in random amounts: every message comes out
// intact, with its own descriptor.
func TestBufferedSourceAttribution(t *testing.T) {
	for seed := range 300 {
		rng := rand.New(rand.NewPCG(uint64(seed), 1))
		q := &skbQueue{}
		if seed%2 == 1 {
			q.rng = rng
		}
		var frames [][]byte
		var files []*os.File
		for seq := range 1 + rng.IntN(30) {
			size := rng.IntN(200)
			if rng.IntN(8) == 0 {
				size = recvBufferSize - 100 + rng.IntN(2*recvBufferSize)
			}
			f := bodyFrame(t, uint16(seq), size)
			var fd *os.File
			if rng.IntN(3) == 0 {
				fd = tempFile(t)
			}
			frames, files = append(frames, f), append(files, fd)
			cut := len(f)
			if rng.IntN(4) == 0 {
				cut = 1 + rng.IntN(len(f))
			}
			q.q = append(q.q, skb{data: f[:cut], fd: fd})
			if cut < len(f) {
				q.q = append(q.q, skb{data: f[cut:]})
			}
		}
		b := q.source()
		for i, want := range frames {
			h, body, fd, lost, err := b.next(DefaultMaxMessageSize, nil)
			if err != nil || lost {
				t.Fatalf("seed %d message %d: %v %v", seed, i, err, lost)
			}
			if h.seq != uint16(i) || !bytes.Equal(body, want[frameHeaderLen:]) {
				t.Fatalf("seed %d: message %d garbled", seed, i)
			}
			if fd != files[i] {
				t.Fatalf("seed %d message %d: descriptor %v, want %v", seed, i, fd, files[i])
			}
		}
		if _, _, _, _, err := b.next(DefaultMaxMessageSize, nil); err != io.EOF || b.ready() {
			t.Fatalf("seed %d: at the end: %v", seed, err)
		}
	}
}

// ready is true exactly when the next message needs no further receive.
func TestBufferedSourceReady(t *testing.T) {
	f1, f2, f3 := bodyFrame(t, 1, 10), bodyFrame(t, 2, 10), bodyFrame(t, 3, 10)
	all := bytes.Join([][]byte{f1, f2, f3}, nil)
	for _, cut := range []int{len(f2) - 1, frameHeaderLen, 3, 0} {
		q := &skbQueue{q: []skb{{data: all[:len(f1)+cut]}, {data: all[len(f1)+cut:]}}}
		receives := 0
		b := q.source()
		b.recv = func(p []byte) (int, *os.File, bool, error) {
			receives++
			// One piece per receive.
			if receives == 1 {
				return q.recv(p[:len(f1)+cut])
			}
			return q.recv(p)
		}
		if b.ready() {
			t.Fatal("ready before anything was received")
		}
		if _, _, _, _, err := b.next(DefaultMaxMessageSize, nil); err != nil {
			t.Fatal(err)
		}
		if b.ready() {
			t.Fatalf("cut %d: ready with part of a message", cut)
		}
		if _, _, _, _, err := b.next(DefaultMaxMessageSize, nil); err != nil {
			t.Fatal(err)
		}
		// A split header is completed by a receive, which brings what
		// follows; a split body is read exactly.
		if want := cut < frameHeaderLen; b.ready() != want {
			t.Fatalf("cut %d: ready %v after the second message", cut, !want)
		}
	}
	// An invalid length is reported without waiting.
	bad := bytes.Clone(f2)
	copy(bad[msgHeaderLen:], []byte{0, 0, 0, 1})
	b := (&skbQueue{q: []skb{{data: append(bytes.Clone(f1), bad[:frameHeaderLen]...)}}}).source()
	if _, _, _, _, err := b.next(DefaultMaxMessageSize, nil); err != nil || !b.ready() {
		t.Fatal(err, b.ready())
	}
	if _, _, _, _, err := b.next(DefaultMaxMessageSize, nil); !errors.Is(err, errProtocol) {
		t.Fatal(err)
	}
}

// Descriptors of messages that are never returned are closed.
func TestBufferedSourceClosesDescriptors(t *testing.T) {
	closed := func(f *os.File) bool {
		_, err := f.Stat()
		return errors.Is(err, os.ErrClosed)
	}
	f1 := bodyFrame(t, 1, 10)
	f2 := bodyFrame(t, 2, 10)

	// Received, but the session ends first.
	fd := tempFile(t)
	b := (&skbQueue{q: []skb{{data: f1}, {data: f2, fd: fd}}}).source()
	if _, _, got, _, err := b.next(DefaultMaxMessageSize, nil); err != nil || got != nil {
		t.Fatal(got, err)
	}
	b.close()
	if !closed(fd) || b.ready() {
		t.Fatal("buffered descriptor left open")
	}

	// A truncated message, header or body.
	for _, cut := range []int{5, len(f1) - 2} {
		fd := tempFile(t)
		b := (&skbQueue{q: []skb{{data: f1[:cut], fd: fd}}}).source()
		_, _, got, _, err := b.next(DefaultMaxMessageSize, nil)
		b.close()
		if err != io.ErrUnexpectedEOF || got != nil || !closed(fd) {
			t.Fatal(cut, got, err)
		}
	}

	// A second descriptor for one message.
	first, second := tempFile(t), tempFile(t)
	b = (&skbQueue{q: []skb{{data: f1[:5], fd: first}, {data: f1[5:], fd: second}}}).source()
	_, _, got, _, err := b.next(DefaultMaxMessageSize, nil)
	if err != nil || got != first || !closed(second) {
		t.Fatal(got, err)
	}
}

// Arbitrary bytes arriving in arbitrary pieces, some with descriptors,
// never panic the buffered path.
func FuzzBufferedSource(f *testing.F) {
	two := append(bodyFrame(f, 1, 10), bodyFrame(f, 2, recvBufferSize)...)
	f.Add(two, uint64(1))
	f.Add([]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3}, uint64(2))
	f.Fuzz(func(t *testing.T, in []byte, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 2))
		fd := tempFile(t)
		q := &skbQueue{rng: rng}
		for rest := in; len(rest) > 0; {
			n := 1 + rng.IntN(len(rest))
			k := skb{data: rest[:n]}
			if rng.IntN(4) == 0 {
				k.fd = fd
			}
			q.q, rest = append(q.q, k), rest[n:]
		}
		b := q.source()
		defer b.close()
		for {
			b.ready()
			if _, body, _, _, err := b.next(1<<16, nil); err != nil {
				return
			} else {
				parseAttrs(body)
			}
		}
	})
}
