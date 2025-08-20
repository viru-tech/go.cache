package go_cache

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBackgroundWatcherRunUpdate(t *testing.T) {
	t.Parallel()

	t.Run("ok", func(t *testing.T) {
		t.Parallel()

		operationCall := make(chan struct{})

		s := NewBackgroundWatcher()
		err := s.RunUpdate(&UpdateConfig{
			Name:            "ok",
			Every:           10 * time.Millisecond,
			BackoffDuration: 100 * time.Millisecond,
			Operation: func() error {
				operationCall <- struct{}{}
				return nil
			},
		}, false)
		require.NoError(t, err)

		<-operationCall
		s.Close()

		s.cacheInfo.mu.Lock()
		_, exists := s.cacheInfo.LastUpdate["ok"]
		s.cacheInfo.mu.Unlock()
		require.True(t, exists)
	})

	t.Run("retry", func(t *testing.T) {
		t.Parallel()

		operationCall := make(chan struct{})

		attempts := make(chan error, 3)

		s := NewBackgroundWatcher()
		err := s.RunUpdate(&UpdateConfig{
			Name:            "error",
			Every:           10 * time.Millisecond,
			BackoffDuration: 100 * time.Millisecond,
			Operation: func() error {
				if len(attempts) < 3 {
					err := errors.New("error test")
					attempts <- err
					return err
				}

				operationCall <- struct{}{}
				return nil
			},
		}, false)
		require.NoError(t, err)

		<-operationCall
		require.Len(t, attempts, 3)
		s.Close()
		close(attempts)

		s.cacheInfo.mu.Lock()
		_, exists := s.cacheInfo.LastUpdate["error"]
		s.cacheInfo.mu.Unlock()
		require.True(t, exists)
	})
}
