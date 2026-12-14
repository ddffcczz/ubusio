package ubusio

import (
	"errors"
	"strings"
	"testing"

	"github.com/ddffcczz/ubusio/internal/blob"
)

func TestOverlongAttributeFailsInsteadOfDisappearing(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	ctx := ctxT(t)
	overlong := strings.Repeat("x", blob.MaxLen)
	if _, err := c.Objects(ctx, overlong); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Objects: got %v", err)
	}
	if _, err := c.Lookup(ctx, overlong); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Lookup: got %v", err)
	}
}
