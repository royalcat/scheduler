package scheduler

import "log/slog"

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

type Option interface {
	apply(*options)
}

type logOption struct {
	logger *slog.Logger
}

func (o logOption) apply(opts *options) {
	opts.logger = o.logger
}

func WithLogger(logger *slog.Logger) Option {
	return logOption{logger: logger}
}

type bufferSizeOption int

func (o bufferSizeOption) apply(opts *options) {
	opts.bufferSize = int(o)
}

func WithBufferSize(size int) Option {
	return bufferSizeOption(size)
}
