package ubusio

import (
	"errors"
	"fmt"
)

// Status is a ubus status code. Non-zero values are errors and can be
// compared with errors.Is, e.g. errors.Is(err, ubusio.StatusNotFound).
type Status int32

// Status codes. Codes 11 to 13 are not known to ubus releases before
// 2022 (e.g. OpenWrt 21.02); such peers report them as unknown errors.
const (
	StatusOK               Status = 0
	StatusInvalidCommand   Status = 1
	StatusInvalidArgument  Status = 2
	StatusMethodNotFound   Status = 3
	StatusNotFound         Status = 4
	StatusNoData           Status = 5
	StatusPermissionDenied Status = 6
	StatusTimeout          Status = 7
	StatusNotSupported     Status = 8
	StatusUnknownError     Status = 9
	StatusConnectionFailed Status = 10
	StatusNoMemory         Status = 11
	StatusParseError       Status = 12
	StatusSystemError      Status = 13
)

var statusText = [...]string{
	"success",
	"invalid command",
	"invalid argument",
	"method not found",
	"not found",
	"no response",
	"permission denied",
	"request timed out",
	"operation not supported",
	"unknown error",
	"connection failed",
	"out of memory",
	"parsing message data failed",
	"system error",
}

func (s Status) String() string {
	if s >= 0 && int(s) < len(statusText) {
		return statusText[s]
	}
	return fmt.Sprintf("status %d", int32(s))
}

// Error implements error.
func (s Status) Error() string { return "ubus: " + s.String() }

// Errors returned by the library. Library errors never include message
// payloads.
var (
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("ubusio: connection closed")
	// ErrConnectionLost is returned for requests that were in flight
	// (or could not be sent) when the connection to ubusd broke. Such
	// requests are never retried automatically: they may or may not
	// have been executed.
	ErrConnectionLost = errors.New("ubusio: connection lost")
	// ErrMessageTooLarge is returned when an outgoing message exceeds
	// the configured maximum message size. Nothing was sent.
	ErrMessageTooLarge = errors.New("ubusio: message too large")
	// ErrWriteTimeout is returned when ubusd did not accept a message
	// within the write timeout (see WithWriteTimeout). Nothing was sent.
	ErrWriteTimeout = errors.New("ubusio: write timeout")
	// ErrInvalidName is returned for empty names or names containing
	// NUL bytes (object paths, methods, event types and patterns).
	ErrInvalidName = errors.New("ubusio: invalid name")
	// ErrProtocol reports a malformed message received from ubusd. The
	// connection is closed when the framing itself is broken.
	ErrProtocol = errProtocol
)

// Error describes a failed operation. It wraps the underlying cause,
// typically a Status or one of the Err* values. It names the operation,
// object and method but never contains message data.
type Error struct {
	Op     string
	Path   string
	Method string
	Err    error
}

func (e *Error) Error() string {
	s := "ubusio: " + e.Op
	if e.Path != "" {
		s += " " + e.Path
	}
	if e.Method != "" {
		s += " " + e.Method
	}
	return s + ": " + e.Err.Error()
}

func (e *Error) Unwrap() error { return e.Err }

func opError(op, path, method string, err error) error {
	if err == nil {
		return nil
	}
	return &Error{Op: op, Path: path, Method: method, Err: err}
}
