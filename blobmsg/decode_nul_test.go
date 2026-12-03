package blobmsg

import (
	"bytes"
	"errors"
	"testing"
)

// A NUL byte anywhere inside a received name or string is rejected.
func TestDecodeRejectsEmbeddedNUL(t *testing.T) {
	enc, err := Marshal(Table{{"nnnn", "vvvv"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, word := range []string{"nnnn", "vvvv"} {
		at := bytes.Index(enc, []byte(word))
		for i := range len(word) {
			b := bytes.Clone(enc)
			b[at+i] = 0
			if _, err := Unmarshal(b); !errors.Is(err, ErrMalformed) {
				t.Errorf("NUL at byte %d of %s: %v", i, word, err)
			}
		}
	}
}
