package ubusio

import (
	"bytes"
	"testing"
)

// FuzzReadFrame feeds arbitrary bytes to the frame reader and attribute
// parser, as the reader goroutine would.
func FuzzReadFrame(f *testing.F) {
	m := newMsg(msgInvoke, 1, 2)
	m.u32(attrObjID, 2)
	m.str(attrMethod, "m")
	m.nested(attrData, func(b []byte) ([]byte, error) { return append(b, 0x83, 0, 0, 9, 0, 1, 's', 0, 0, 0, 0, 0), nil })
	frame, _ := m.finish(DefaultMaxMessageSize)
	f.Add(frame)
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4})
	f.Add([]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3})

	f.Fuzz(func(t *testing.T, in []byte) {
		r := bytes.NewReader(in)
		var hb [frameHeaderLen]byte
		for {
			_, body, err := readFrame(r, hb[:], 1<<16)
			if err != nil {
				return
			}
			a, err := parseAttrs(body)
			if err != nil {
				continue
			}
			u32List(a.subscribers)
		}
	})
}
