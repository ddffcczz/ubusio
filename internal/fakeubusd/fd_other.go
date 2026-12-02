//go:build !unix

package fakeubusd

import (
	"io"
	"os"
)

// Descriptor passing is not available on this platform: descriptors are
// never received, and queued ones are closed.
func (c *client) write(it txItem) error {
	if it.fd != nil {
		it.fd.Close()
	}
	_, err := c.nc.Write(it.f)
	return err
}

func (c *client) readHeader(hdr []byte) (*os.File, error) {
	_, err := io.ReadFull(c.nc, hdr)
	return nil, err
}
