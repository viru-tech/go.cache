package go_cache

import (
	"encoding/json"
	"sync"
	"time"
)

type cacheInfoLocked struct {
	cacheInfo

	mu sync.Mutex
}

type cacheInfo struct {
	LastUpdate map[string]time.Time `json:"last_update"`
}

func newCacheInfoLocked() *cacheInfoLocked {
	return &cacheInfoLocked{
		cacheInfo: cacheInfo{
			LastUpdate: make(map[string]time.Time),
		},
	}
}

// MarshalJSON marshals cache info into a valid JSON.
func (i *cacheInfoLocked) MarshalJSON() ([]byte, error) {
	i.mu.Lock()
	defer i.mu.Unlock()

	return json.Marshal(i.cacheInfo)
}

func (i *cacheInfoLocked) setUpdateTime(name string, t time.Time) {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.LastUpdate[name] = t
}
