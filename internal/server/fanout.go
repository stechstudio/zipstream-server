package server

import (
	"context"
	"io"
	"sync"
)

// sink is one place a zip stream goes. n and err are read once the stream is over.
type sink struct {
	w        io.Writer
	required bool
	n        int64
	err      error
	dead     bool
}

// fanout writes one zip stream to several sinks. A sink that fails is dropped;
// the stream stops when a required sink fails or none is left, and then cancel
// stops the sources too.
type fanout struct {
	mu     sync.Mutex
	sinks  []*sink
	cancel context.CancelFunc
}

func newFanout(cancel context.CancelFunc) *fanout { return &fanout{cancel: cancel} }

func (f *fanout) add(w io.Writer, required bool) *sink {
	s := &sink{w: w, required: required}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sinks = append(f.sinks, s)
	return s
}

// kill drops s, for example when the visitor leaves. err says why.
func (f *fanout) kill(s *sink, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s.dead {
		return
	}
	s.dead, s.err = true, err
	if f.stoppedLocked() != nil {
		f.cancel()
	}
}

func (f *fanout) alive(s *sink) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !s.dead
}

func (f *fanout) stoppedLocked() error {
	var first error
	live := 0
	for _, s := range f.sinks {
		switch {
		case !s.dead:
			live++
		case s.required:
			return s.err
		case first == nil:
			first = s.err
		}
	}
	if live == 0 {
		if first == nil {
			first = io.ErrClosedPipe
		}
		return first
	}
	return nil
}

// Write doesn't hold the lock while writing, so kill never waits on a slow sink.
func (f *fanout) Write(p []byte) (int, error) {
	for _, s := range f.sinks {
		if !f.alive(s) {
			continue
		}
		n, err := s.w.Write(p)
		s.n += int64(n)
		if err != nil {
			f.kill(s, err)
		}
	}
	f.mu.Lock()
	err := f.stoppedLocked()
	f.mu.Unlock()
	if err != nil {
		return 0, err
	}
	return len(p), nil
}
