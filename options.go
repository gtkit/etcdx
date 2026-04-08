package etcdx

type Option func(*newOptions)

type newOptions struct {
	logger Logger
}

func WithLogger(logger Logger) Option {
	return func(opts *newOptions) {
		opts.logger = logger
	}
}
