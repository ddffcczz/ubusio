package ubusio

import "time"

// Default socket paths. DefaultSocketPath is used by OpenWrt 21.02 and
// later; LegacySocketPath by older releases and is tried when the default
// does not exist and no explicit path was configured.
const (
	DefaultSocketPath = "/var/run/ubus/ubus.sock"
	LegacySocketPath  = "/var/run/ubus.sock"
)

// Defaults for the corresponding options.
const (
	DefaultMaxInflight    = 64
	DefaultRequestTimeout = 30 * time.Second
	DefaultWriteTimeout   = 10 * time.Second
	// DefaultMemoryBudget bounds the received data a connection buffers
	// at any time: unconsumed replies, queued events, notifications and
	// method calls. Sized for routers.
	DefaultMemoryBudget = 4 << 20
	// DefaultMaxReplies and DefaultMaxReplyBytes bound the replies that
	// CallMany and NotifyWait accumulate.
	DefaultMaxReplies     = 1024
	DefaultMaxReplyBytes  = 4 << 20
	DefaultHandlerWorkers = 4
	DefaultHandlerQueue   = 64
)

type options struct {
	socketPath      string
	explicitPath    bool
	maxMessageSize  int
	maxInflight     int
	requestTimeout  time.Duration
	writeTimeout    time.Duration
	memoryBudget    int
	maxReplies      int
	maxReplyBytes   int
	restoreAttempts int
	restoreBackoff  Backoff
	lookupCache     bool
	handlerWorkers  int
	handlerQueue    int
	overloadStatus  Status
	maxDepth        int
	reconnect       Backoff
	lazy            bool
	onReconnect     func(*Conn, error)
	onDisconnect    func(*Conn, error)
	hooks           testHooks
}

func defaultOptions() options {
	return options{
		socketPath:      DefaultSocketPath,
		maxMessageSize:  DefaultMaxMessageSize,
		maxInflight:     DefaultMaxInflight,
		requestTimeout:  DefaultRequestTimeout,
		writeTimeout:    DefaultWriteTimeout,
		memoryBudget:    DefaultMemoryBudget,
		maxReplies:      DefaultMaxReplies,
		maxReplyBytes:   DefaultMaxReplyBytes,
		restoreAttempts: DefaultRestoreAttempts,
		restoreBackoff:  ExponentialBackoff(200*time.Millisecond, 10*time.Second),
		lookupCache:     true,
		handlerWorkers:  DefaultHandlerWorkers,
		handlerQueue:    DefaultHandlerQueue,
		overloadStatus:  StatusNoMemory,
	}
}

// Option configures a Conn.
type Option func(*options)

// WithSocketPath sets the ubusd socket path. Without it the default path
// is used, falling back to LegacySocketPath when the default is missing.
func WithSocketPath(path string) Option {
	return func(o *options) {
		o.socketPath = path
		o.explicitPath = true
	}
}

// WithMaxMessageSize sets the largest message, in bytes, that is sent or
// accepted. It must not exceed the ubusd limit (1 MiB by default), since
// ubusd drops clients that send bigger messages.
func WithMaxMessageSize(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.maxMessageSize = n
		}
	}
}

// WithMaxInflight limits the number of concurrent outgoing requests.
// Further requests wait for a free slot or for their context.
func WithMaxInflight(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.maxInflight = n
		}
	}
}

// WithRequestTimeout sets the timeout applied to requests whose context
// has no deadline. It does not bound the wait for a new connection in
// notifications and registrations; give those a context deadline. Zero
// disables the implicit timeout; a registration or removal that ubusd
// never answers then lasts, also after its caller gave up, until the
// connection is lost or closed, and Shutdown waits for a registration as
// long as its own context allows.
func WithRequestTimeout(d time.Duration) Option {
	return func(o *options) { o.requestTimeout = d }
}

// WithWriteTimeout bounds every socket write, whatever the context, so
// that a stuck ubusd cannot block callers or handler workers forever.
// Zero disables the bound (contexts still apply).
func WithWriteTimeout(d time.Duration) Option {
	return func(o *options) { o.writeTimeout = d }
}

// WithMemoryBudget sets the connection-wide budget, in bytes of message
// data, for everything received but not yet consumed: replies waiting
// for their caller, queued events, notifications and method calls. When
// it is exhausted, requests fail with ErrMemoryBudget, events and
// notifications are dropped (and counted) and method calls are answered
// with the overload status. It is raised to at least one maximum-size
// message.
func WithMemoryBudget(bytes int) Option {
	return func(o *options) {
		if bytes > 0 {
			o.memoryBudget = bytes
		}
	}
}

// WithReplyLimits bounds the number and total size (in bytes of message
// data) of the replies accumulated by CallMany, CallIDMany and
// NotifyWait and of the objects listed by Objects and wildcard Lookup;
// beyond them these fail with ErrTooManyReplies. CallEach is not limited
// by them since it does not accumulate.
func WithReplyLimits(maxReplies, maxBytes int) Option {
	return func(o *options) {
		if maxReplies > 0 {
			o.maxReplies = maxReplies
		}
		if maxBytes > 0 {
			o.maxReplyBytes = maxBytes
		}
	}
}

// WithLookupCache enables or disables caching of path to object id
// lookups made by Call (enabled by default). Cached ids are dropped when
// ubusd reports the object as gone and after reconnects.
func WithLookupCache(enabled bool) Option {
	return func(o *options) { o.lookupCache = enabled }
}

// WithHandlerWorkers sets the number of goroutines running method,
// event and notification handlers, and the size of the queue in front of
// them. When the queue is full, method calls are answered with the
// overload status (see WithOverloadStatus) and events are dropped.
func WithHandlerWorkers(workers, queue int) Option {
	return func(o *options) {
		if workers > 0 {
			o.handlerWorkers = workers
		}
		if queue > 0 {
			o.handlerQueue = queue
		}
	}
}

// WithOverloadStatus sets the status returned to callers when the
// handler queue is full. The default is StatusNoMemory; use
// StatusUnknownError for callers on ubus releases that predate it.
func WithOverloadStatus(s Status) Option {
	return func(o *options) { o.overloadStatus = s }
}

// WithMaxDepth sets the nesting limit for decoding message data.
func WithMaxDepth(n int) Option {
	return func(o *options) { o.maxDepth = n }
}
