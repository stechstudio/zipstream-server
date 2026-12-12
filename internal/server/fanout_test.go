package server

import (
	"bytes"
	"errors"
	"testing"
)

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("broken") }

func TestFanoutKeepsGoingWhileASinkLives(t *testing.T) {
	cancelled := false
	f := newFanout(func() { cancelled = true })
	var buf bytes.Buffer
	bad := f.add(errWriter{}, false)
	good := f.add(&buf, false)
	if _, err := f.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	if bad.err == nil || good.n != 2 || buf.String() != "hi" || cancelled {
		t.Fatalf("bad %v, good %d, cancelled %v", bad.err, good.n, cancelled)
	}
	f.kill(good, errors.New("gone"))
	if _, err := f.Write([]byte("x")); err == nil || !cancelled {
		t.Fatalf("err %v, cancelled %v", err, cancelled)
	}
}

func TestFanoutStopsWhenRequiredSinkDies(t *testing.T) {
	cancelled := false
	f := newFanout(func() { cancelled = true })
	var buf bytes.Buffer
	f.add(errWriter{}, true)
	f.add(&buf, false)
	if _, err := f.Write([]byte("hi")); err == nil || !cancelled {
		t.Fatalf("err %v, cancelled %v", err, cancelled)
	}
}
