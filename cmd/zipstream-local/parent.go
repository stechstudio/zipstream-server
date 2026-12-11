package main

import (
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/stechstudio/zipstream-server/internal/config"
)

const readyTimeout = 10 * time.Second

// A parent holds the socket and runs one active worker on it. Supervisor
// only ever sees the parent.
type parent struct {
	self    string // how we were started (bin/current), so workers follow the link
	cfgPath string
	lnFile  *os.File // the listening socket, handed to every worker as fd 3
	spawn   chan spawnReq
}

type worker struct {
	pid   int
	cmd   *exec.Cmd
	ready chan struct{} // closed when it reports ready
	done  chan struct{} // closed when it exits
	err   error
}

type spawnReq struct {
	cmd *exec.Cmd
	err chan error
}

func runParent(self, cfgPath string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	ln, err := listen(cfg)
	if err != nil {
		return err
	}
	lnFile, err := ln.File()
	ln.Close()
	if err != nil {
		return err
	}
	p := &parent{self: self, cfgPath: cfgPath, lnFile: lnFile, spawn: make(chan spawnReq)}
	go spawner(p.spawn)

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)

	active, err := p.start()
	if err != nil {
		return err
	}
	if err := waitReady(active); err != nil {
		return err
	}
	log.Printf("listening on %s; worker %d serving", cfg.Socket, active.pid)

	for {
		select {
		case s := <-sigs:
			if s == syscall.SIGHUP {
				continue
			}
			log.Printf("%s: stopping; workers finish their downloads on their own", s)
			active.cmd.Process.Signal(syscall.SIGTERM)
			return nil
		case <-active.done:
			return fmt.Errorf("worker %d exited (%v); stopping so the supervisor starts a fresh server", active.pid, active.err)
		}
	}
}

// spawner starts every worker from one locked OS thread that lives as long as
// the parent: on Linux, Pdeathsig fires when the starting thread exits, not
// the process.
func spawner(reqs chan spawnReq) {
	runtime.LockOSThread()
	for r := range reqs {
		r.err <- r.cmd.Start()
	}
}

// start runs a worker from p.self. It doesn't wait for it to be ready.
func (p *parent) start() (*worker, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(p.self, "-worker", "-config", p.cfgPath)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{p.lnFile, w} // fds 3 and 4
	cmd.Env = append(os.Environ(), parentEnv+"="+strconv.Itoa(os.Getpid()))
	cmd.SysProcAttr = workerAttr()
	errc := make(chan error, 1)
	p.spawn <- spawnReq{cmd, errc}
	err = <-errc
	w.Close()
	if err != nil {
		r.Close()
		return nil, err
	}
	wk := &worker{pid: cmd.Process.Pid, cmd: cmd, ready: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer r.Close()
		b := make([]byte, 1)
		if n, _ := r.Read(b); n == 1 {
			close(wk.ready)
		}
	}()
	go func() {
		wk.err = wk.cmd.Wait()
		close(wk.done)
	}()
	return wk, nil
}

var errNotReady = errors.New("didn't report ready")

// waitReady waits for a new worker. One that fails is killed.
func waitReady(w *worker) error {
	t := time.NewTimer(readyTimeout)
	defer t.Stop()
	select {
	case <-w.ready:
		return nil
	case <-w.done:
		return fmt.Errorf("worker %d exited before it was ready (%v)", w.pid, w.err)
	case <-t.C:
		w.cmd.Process.Kill()
		<-w.done
		return fmt.Errorf("worker %d %w within %s", w.pid, errNotReady, readyTimeout)
	}
}
