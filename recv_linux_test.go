package ubusio

import (
	"bytes"
	"io"
	"os"
	"syscall"
	"testing"
)

// What the kernel does with descriptors between other messages that are
// all queued before the first receive.
func TestBufferedSourceKernel(t *testing.T) {
	a, b := unixPair(t)
	sizes := []int{10, 10, 10, 40, 3 * recvBufferSize, 10, 5000, 10, 10, 10}
	withFD := map[int]bool{1: true, 3: true, 4: true, 6: true, 7: true, 9: true}
	var frames [][]byte
	probes := map[int]*os.File{}
	for i, size := range sizes {
		f := bodyFrame(t, uint16(i), size)
		frames = append(frames, f)
		if !withFD[i] {
			if _, err := a.Write(f); err != nil {
				t.Fatal(err)
			}
			continue
		}
		r, w := pipeT(t)
		probes[i] = r
		if _, _, err := a.WriteMsgUnix(f, syscall.UnixRights(int(w.Fd())), nil); err != nil {
			t.Fatal(err)
		}
		w.Close()
	}
	a.CloseWrite()
	src := newFrameSource(b)
	defer src.close()
	for i, want := range frames {
		h, body, fd, lost, err := src.next(DefaultMaxMessageSize, nil)
		if err != nil || lost || h.seq != uint16(i) || !bytes.Equal(body, want[frameHeaderLen:]) {
			t.Fatal(i, err, lost, h.seq)
		}
		if (fd != nil) != withFD[i] {
			t.Fatalf("message %d: descriptor %v", i, fd)
		}
		if fd == nil {
			continue
		}
		// It is the one sent with this message.
		if _, err := fd.Write([]byte{byte(i)}); err != nil {
			t.Fatal(i, err)
		}
		fd.Close()
		if got, err := io.ReadAll(probes[i]); err != nil || len(got) != 1 || got[0] != byte(i) {
			t.Fatal(i, got, err)
		}
	}
	if _, _, _, _, err := src.next(DefaultMaxMessageSize, nil); err != io.EOF {
		t.Fatal(err)
	}
}
