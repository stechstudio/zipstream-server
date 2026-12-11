// Package store keeps accepted lists until their one download starts.
package store

import (
	"sync"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// Entry is an accepted list with its looked-up sizes and the app's secret,
// which signs the callback.
type Entry struct {
	List   protocol.List
	Sizes  []int64
	Size   int64
	Secret []byte
}

// Store hands each entry out once.
type Store interface {
	// Put fails only when the entry can't be kept (a full disk, say).
	Put(id string, e Entry, ttl time.Duration) error
	Take(id string) (Entry, bool)
}

type item struct {
	e       Entry
	expires time.Time
}

// Memory is an in-process Store.
type Memory struct {
	mu  sync.Mutex
	now func() time.Time
	m   map[string]item
}

func NewMemory(now func() time.Time) *Memory {
	return &Memory{now: now, m: map[string]item{}}
}

func (s *Memory) Put(id string, e Entry, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for k, it := range s.m {
		if now.After(it.expires) {
			delete(s.m, k)
		}
	}
	s.m[id] = item{e, now.Add(ttl)}
	return nil
}

func (s *Memory) Take(id string) (Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.m[id]
	delete(s.m, id)
	if !ok || s.now().After(it.expires) {
		return Entry{}, false
	}
	return it.e, true
}

// Len reports how many entries are held.
func (s *Memory) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.m)
}
