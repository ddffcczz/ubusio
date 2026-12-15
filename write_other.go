//go:build !unix

package ubusio

import "net"

// tryWriter writes nothing here: every write takes the waiting path.
type tryWriter struct{}

func (*tryWriter) init(net.Conn) {}

func (*tryWriter) write([]byte) (int, error) { return 0, nil }
