package ubusio

import (
	"context"
	"time"
)

// Backoff returns the delay before reconnect attempt n (starting at 1).
type Backoff func(attempt int) time.Duration

type registry struct{}

func (r *registry) init() {}

type reconnector struct{}

func (r *reconnector) wait() {}

func (r *reconnector) connectNow(ctx context.Context, c *Conn) (*session, error) {
	return nil, ErrConnectionLost
}

func (c *Conn) lost(s *session, err error) {}

func (c *Conn) incoming(s *session, m *message) {}
