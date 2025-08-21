package main

import (
	"sync/atomic"
	"time"

	cache "github.com/viru-tech/go.cache"
	"go.uber.org/zap"
)

func main() {
	logger := zap.L()
	// local cache for fast data access
	var memoryCache atomic.Value

	// create new background watcher
	w := cache.NewBackgroundWatcher(
		cache.WithBackgroundWatcherLogger(logger),
		cache.WithBackgroundWatcherMaxRetries(2),
	)
	// close background watcher before exiting the application
	defer w.Close()

	err := w.RunUpdate(&cache.UpdateConfig{
		Name:            "example_name",
		WarmUp:          true,
		Every:           100 * time.Millisecond,
		BackoffDuration: 100 * time.Millisecond,
		Operation: func() error {
			data := loadData()
			memoryCache.Store(data)
			return nil
		},
	}, false)
	if err != nil {
		logger.Error("failed to run cache update", zap.Error(err))
		return
	}

	time.Sleep(time.Second)
}

func loadData() struct{} {
	return struct{}{}
}
