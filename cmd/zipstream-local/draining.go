package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// A draining worker no longer answers /health, so it reports the downloads it
// is still finishing in <socket>.draining.<pid>: the count, rewritten in place
// at a fixed width, under a lock held for as long as the worker lives. A file
// whose lock nobody holds is stale. The app's zipstream:status reads these.
const drainingInfix = ".draining."

// reportDraining keeps the file up to date until the returned stop is called.
// Failing to write it costs only the status report, so it never stops a drain.
func reportDraining(sock string, count func() int64) (stop func()) {
	path := fmt.Sprintf("%s%s%d", sock, drainingInfix, os.Getpid())
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		log.Printf("can't report draining downloads: %v", err)
		return func() {}
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		log.Printf("can't report draining downloads: %v", err)
		f.Close()
		os.Remove(path)
		return func() {}
	}
	write := func(n int64) { f.WriteAt([]byte(fmt.Sprintf("%10d\n", n)), 0) }
	last := count()
	write(last)

	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				if n := count(); n != last {
					last = n
					write(n)
				}
			}
		}
	}()
	return func() {
		close(done)
		<-finished
		os.Remove(path)
		f.Close()
	}
}

// clearStaleDraining removes draining files left by workers that were killed.
func clearStaleDraining(sock string) {
	dir, prefix := filepath.Dir(sock), filepath.Base(sock)+drainingInfix
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		path := filepath.Join(dir, e.Name())
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
			os.Remove(path)
		}
		f.Close()
	}
}
