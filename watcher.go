package go_cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"go.uber.org/zap"
)

const defaultMaxRetries = 3

// UpdateFn updates some cache.
type UpdateFn func() error

// BackgroundWatcherOption configures BackgroundWatcher.
type BackgroundWatcherOption func(w *BackgroundWatcher)

// WithBackgroundWatcherLogger sets passed logger.
func WithBackgroundWatcherLogger(l *zap.Logger) BackgroundWatcherOption {
	return func(w *BackgroundWatcher) {
		w.logger = l
	}
}

// WithBackgroundWatcherMaxRetries sets passed max retries.
func WithBackgroundWatcherMaxRetries(v uint64) BackgroundWatcherOption {
	return func(w *BackgroundWatcher) {
		w.maxRetries = v
	}
}

// BackgroundWatcher knows how to update cache in background.
type BackgroundWatcher struct {
	logger    *zap.Logger
	cacheInfo *cacheInfoLocked
	done      chan struct{}
	workWg    *sync.WaitGroup

	maxRetries uint64
}

// NewBackgroundWatcher returns new BackgroundWatcher
// that will automatically watch cache updates.
func NewBackgroundWatcher(options ...BackgroundWatcherOption) *BackgroundWatcher {
	w := &BackgroundWatcher{
		logger:    zap.NewNop(),
		cacheInfo: newCacheInfoLocked(),
		done:      make(chan struct{}),
		workWg:    new(sync.WaitGroup),

		maxRetries: defaultMaxRetries,
	}

	for i := range options {
		options[i](w)
	}

	return w
}

// UpdateConfig contains cache update configuration.
type UpdateConfig struct {
	Operation UpdateFn
	// Name is cache name used for logs and metrics.
	Name string
	// WarmUp causes the cache to warm up.
	WarmUp bool
	// Every is the duration between cache update calls.
	Every time.Duration
	// BackoffDuration is the duration to wait
	// before retrying a failed operation.
	BackoffDuration time.Duration
}

// RunUpdates runs multiple cache updates concurrently in background or one time.
func (w *BackgroundWatcher) RunUpdates(conf []*UpdateConfig, once bool) error {
	for i := range conf {
		c := conf[i]
		if err := w.RunUpdate(c, once); err != nil {
			return fmt.Errorf("failed to run update %s: %w", c.Name, err)
		}
	}

	return nil
}

// RunUpdate runs cache update in background or one time.
func (w *BackgroundWatcher) RunUpdate(conf *UpdateConfig, once bool) error {
	operation := w.monitoredUpdate(conf.Name, conf.Operation)
	if conf.WarmUp || once {
		if err := operation(); err != nil {
			return fmt.Errorf("failed to warm up cache: %w", err)
		}
	}

	if conf.Every == 0 || once {
		return nil
	}

	bfContext, bfCancel := context.WithCancel(context.Background())

	bf := backoff.NewConstantBackOff(conf.BackoffDuration)
	bfWithContext := backoff.WithContext(bf, bfContext)
	bfWithMaxRetries := backoff.WithMaxRetries(bfWithContext, w.maxRetries)

	logRetry := func(err error, t time.Duration) {
		w.logger.Error("failed to update cache, retrying", zap.Error(err), zap.Duration("next", t))
	}

	w.workWg.Go(func() {
		tick := time.NewTicker(conf.Every)
		defer tick.Stop()

		for {
			select {
			case <-w.done:
				bfCancel()
				return
			case <-tick.C:
				if err := backoff.RetryNotify(backoff.Operation(operation), bfWithMaxRetries, logRetry); err != nil {
					w.logger.Error("failed to update cache", zap.Error(err))
				}
			}
		}
	})

	return nil
}

// GroupUpdateConfig contains group cache update configuration or one time.
type GroupUpdateConfig struct {
	// Group contains cache update operations of this group.
	Group []UpdateConfig
	// Every is the duration between group cache update calls.
	// Overrides any config in the Group.
	Every time.Duration
	// BackoffDuration is the duration to wait before retrying a failed operation.
	// Overrides any config in the Group.
	BackoffDuration time.Duration
}

// RunGroupUpdate runs multiple cache updates sequentially in background.
func (w *BackgroundWatcher) RunGroupUpdate(conf GroupUpdateConfig, once bool) error {
	ops := make([]UpdateFn, 0, len(conf.Group))
	for i := range conf.Group {
		c := &conf.Group[i]
		op := w.monitoredUpdate(c.Name, c.Operation)
		if c.WarmUp || once {
			if err := op(); err != nil {
				return fmt.Errorf("failed to warm up cache: %w", err)
			}
		}

		ops = append(ops, op)
	}

	if len(ops) == 0 || conf.Every == 0 || once {
		return nil
	}

	bfContext, bfCancel := context.WithCancel(context.Background())

	bf := backoff.NewConstantBackOff(conf.BackoffDuration)
	bfWithContext := backoff.WithContext(bf, bfContext)
	bfWithMaxRetries := backoff.WithMaxRetries(bfWithContext, w.maxRetries)

	logRetry := func(err error, t time.Duration) {
		w.logger.Error("failed to update group cache, retrying", zap.Error(err), zap.Duration("next", t))
	}

	w.workWg.Go(func() {
		tick := time.NewTicker(conf.Every)
		defer tick.Stop()

		for {
			select {
			case <-w.done:
				bfCancel()
				return
			case <-tick.C:
				for _, operation := range ops {
					err := backoff.RetryNotify(backoff.Operation(operation), bfWithMaxRetries, logRetry)
					if err != nil {
						w.logger.Error("failed to update cache", zap.Error(err))
					}
				}
			}
		}
	})

	return nil
}

// DebugInfo returns cache's debug info.
func (w *BackgroundWatcher) DebugInfo() (json.RawMessage, error) {
	cacheJSON, err := w.cacheInfo.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("failed to marshal cache info: %w", err)
	}

	return cacheJSON, nil
}

// Close stops updating cache,
// releasing the resources.
func (w *BackgroundWatcher) Close() {
	close(w.done)
	w.workWg.Wait()
}

func (w *BackgroundWatcher) monitoredUpdate(cacheName string, op UpdateFn) UpdateFn {
	return func() error {
		var err error

		start := time.Now()
		defer func() {
			observeCacheUpdateHistogram(cacheName, strconv.FormatBool(err != nil), time.Since(start).Seconds())
		}()

		err = op()
		if err != nil {
			return err
		}

		w.cacheInfo.setUpdateTime(cacheName, time.Now())
		return nil
	}
}
