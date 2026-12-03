//go:build !linux

package ubusio

import "net"

// Other systems do not promise where a receive that returns a descriptor
// ends (see bufferedSource), so messages are read one at a time.
func newFrameSource(nc *net.UnixConn) frameSource {
	return &directSource{nc: nc, oob: newOOB()}
}
