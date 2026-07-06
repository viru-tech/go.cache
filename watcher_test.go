package go_cache

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBackgroundWatcherRunUpdate(t *testing.T) {
	t.Parallel()

	t.Run("ok", func(t *testing.T) {
		t.Parallel()

		operationCall := make(chan struct{}, 1)

		s := NewBackgroundWatcher()
		err := s.RunUpdate(&UpdateConfig{
			Name:            "ok",
			Every:           10 * time.Millisecond,
			BackoffDuration: 100 * time.Millisecond,
			Operation: func() error {
				select {
				case operationCall <- struct{}{}:
				default:
				}
				return nil
			},
		}, false)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			select {
			case <-operationCall:
				return true
			default:
				return false
			}
		}, time.Second, 10*time.Millisecond)
		s.Close()

		s.cacheInfo.mu.Lock()
		_, exists := s.cacheInfo.LastUpdate["ok"]
		s.cacheInfo.mu.Unlock()
		require.True(t, exists)
	})

	t.Run("retry", func(t *testing.T) {
		t.Parallel()

		operationCall := make(chan struct{}, 1)

		var attempts atomic.Int32

		s := NewBackgroundWatcher()
		err := s.RunUpdate(&UpdateConfig{
			Name:            "error",
			Every:           10 * time.Millisecond,
			BackoffDuration: 100 * time.Millisecond,
			Operation: func() error {
				if attempts.Add(1) <= 3 {
					return errors.New("error test")
				}

				select {
				case operationCall <- struct{}{}:
				default:
				}
				return nil
			},
		}, false)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			select {
			case <-operationCall:
				return true
			default:
				return false
			}
		}, time.Second, 10*time.Millisecond)
		require.GreaterOrEqual(t, attempts.Load(), int32(4))
		s.Close()

		s.cacheInfo.mu.Lock()
		_, exists := s.cacheInfo.LastUpdate["error"]
		s.cacheInfo.mu.Unlock()
		require.True(t, exists)
	})
}
