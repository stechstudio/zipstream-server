package main

import (
	"context"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/stechstudio/zipstream-server/internal/config"
)

// The contract between a parent and its workers, which must hold across
// versions: fd 3 is the listener, fd 4 is a pipe the worker writes one byte
// to once it's serving, and SIGTERM means stop accepting and drain.
const (
	listenerFD = 3
	readyFD    = 4
	parentEnv  = "ZIPSTREAM_PARENT_PID"
)

func runWorker(cfgPath string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	// FileListener briefly puts the shared socket in blocking mode (it calls
	// os.File.Fd, then sets the copy back to non-blocking). The window is two
	// syscalls long; the parent avoids Fd entirely, since its window would
	// span a whole worker start.
	f := os.NewFile(listenerFD, "listener")
	ln, err := net.FileListener(f)
	f.Close()
	if err != nil {
		return err
	}
	if ul, ok := ln.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	ready := os.NewFile(readyFD, "ready")

	// Keep the handler installed for the whole drain: a second SIGTERM (the
	// parent's, then Pdeathsig, then a supervisor group stop) must not take
	// the default action and cut downloads off.
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	signal.Ignore(syscall.SIGHUP)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-sigs
		cancel()
	}()
	go watchParent(cancel)

	return serve(ctx, cfg, build, ln, func() {
		ready.Write([]byte{1})
		ready.Close()
	})
}

// watchParent drains the worker when its parent dies. Pdeathsig covers this
// on Linux, but misses a parent that died before the worker started and
// doesn't exist elsewhere, so poll too.
func watchParent(drain func()) {
	want, err := strconv.Atoi(os.Getenv(parentEnv))
	if err != nil {
		want = os.Getppid()
	}
	for os.Getppid() == want {
		time.Sleep(time.Second)
	}
	drain()
}
