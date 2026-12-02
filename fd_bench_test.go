//go:build unix

package ubusio

import (
	"net"
	"testing"
)

// The receive path with and without descriptor support, on a stream of
// small messages (the common case).
func benchRead(b *testing.B, read func(nc *net.UnixConn, hb, oob []byte) error) {
	a, c := unixPair(b)
	m := newMsg(msgInvoke, 1, 2)
	m.u32(attrObjID, 2)
	m.str(attrMethod, "method")
	m.nested(attrData, func(d []byte) ([]byte, error) { return append(d, make([]byte, 40)...), nil })
	frame, _ := m.finish(DefaultMaxMessageSize)
	burst := make([]byte, 0, len(frame)*256)
	for i := 0; i < 256; i++ {
		burst = append(burst, frame...)
	}
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := a.Write(burst); err != nil {
				return
			}
		}
	}()
	var hb [frameHeaderLen]byte
	oob := newOOB()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := read(c, hb[:], oob); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(stop)
	a.Close()
	c.Close()
}

func BenchmarkReadFramePlain(b *testing.B) {
	benchRead(b, func(nc *net.UnixConn, hb, _ []byte) error {
		_, _, err := readFrame(nc, hb, 1<<20)
		return err
	})
}

func BenchmarkReadFrameFD(b *testing.B) {
	benchRead(b, func(nc *net.UnixConn, hb, oob []byte) error {
		_, _, _, _, err := readFrameConn(nc, hb, oob, 1<<20, nil)
		return err
	})
}
