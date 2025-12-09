package scheduler

import "log/slog"

// options holds the internal configuration for a Scheduler instance.
type options struct {
	bufferSize int
	logger     *slog.Logger
}

func defaultOptions() *options {
	return &options{
		bufferSize: 100,
		logger:     slog.Default(),
	}
}

// Option is the interface implemented by all scheduler configuration options.
// Use the With* functions to create Option values.
type Option interface {
	apply(*options)
}

type logOption struct {
	logger *slog.Logger
}

func (o logOption) apply(opts *options) {
	opts.logger = o.logger
}

// WithLogger sets a custom structured logger for the scheduler.
//
// The logger is used for internal warnings and errors, such as when
// the task buffer is full.
//
// If not specified, slog.Default() is used.
//
// Example:
//
//	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
//	s := scheduler.NewScheduler(handler, scheduler.WithLogger(logger))
func WithLogger(logger *slog.Logger) Option {
	return logOption{logger: logger}
}

type bufferSizeOption int

func (o bufferSizeOption) apply(opts *options) {
	opts.bufferSize = int(o)
}

// WithBufferSize sets the buffer size for internal channels.
//
// This affects two channels:
//   - The channel for incoming new tasks (from AddTask calls)
//   - The channel for tasks ready to execute
//
// Increase this value if:
//   - You're adding many tasks rapidly from multiple goroutines
//   - Your handler function is slow and tasks queue up
//
// Default is 100. If the buffer fills up, AddTask will block until
// space is available, and a warning will be logged.
//
// Example:
//
//	s := scheduler.NewScheduler(handler, scheduler.WithBufferSize(1000))
func WithBufferSize(size int) Option {
	return bufferSizeOption(size)
}
