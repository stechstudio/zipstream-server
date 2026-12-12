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
	path    string // self, found on PATH if it has no slash
	cfgPath string
	// ln is the listening socket, handed to every worker as fd 3. It's
	// reached through raw, never os.File.Fd: Fd puts the socket in blocking
	// mode, and the mode is shared with every worker. A worker that then
	// calls accept blocks in the kernel, and can't drain until another
	// connection arrives.
	raw   syscall.RawConn
	spawn chan func()
	// lock is held for the parent's life, so a second parent on this socket
	// fails. It lives here, not in a local: a collected *os.File closes and
	// silently drops the lock.
	lock    *os.File
	sock    string
	sockIno uint64 // the socket file we bound, to notice it go away
	addr    string // service mode: the TCP address we bound, in place of sock
}

type worker struct {
	pid   int
	proc  *os.Process
	ready chan struct{} // closed when it reports ready
	done  chan struct{} // closed when it exits
	err   error
}

func runParent(self, cfgPath string) error {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return err
	}
	var lock *os.File
	if !cfg.Service() {
		// In service mode the port is the lock: a second bind fails.
		if lock, err = lockSocket(cfg.Socket); err != nil {
			return err
		}
		clearStaleDraining(cfg.Socket)
	}
	ln, err := listen(cfg)
	if err != nil {
		return err
	}
	var ino uint64
	if !cfg.Service() {
		st, err := os.Stat(cfg.Socket)
		if err != nil {
			return err
		}
		ino = inode(st)
	}
	raw, err := ln.(syscall.Conn).SyscallConn()
	if err != nil {
		return err
	}
	path, err := exec.LookPath(self)
	if err != nil {
		return err
	}
	p := &parent{self: self, path: path, cfgPath: cfgPath, raw: raw, spawn: make(chan func()),
		lock: lock, sock: cfg.Socket, sockIno: ino, addr: cfg.Listen}
	go spawner(p.spawn)

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)

	// Snapshot the files before each start, so a change made while a worker
	// starts up is compared against what that worker actually loaded.
	activeState := p.state()
	active, err := p.start()
	if err != nil {
		return err
	}
	if err := waitReady(active); err != nil {
		return err
	}
	log.Printf("listening on %s; worker %d serving", cfg.Address(), active.pid)

	var (
		pending      *worker
		pendingState fileState
		pendingTimer *time.Timer
		failedState  fileState
		failed       bool
		draining     = map[*worker]bool{}
		drained      = make(chan *worker)
		tick         = time.NewTicker(time.Second)
	)
	defer tick.Stop()

	reload := func(s fileState) error {
		if err := p.applySocket(); err != nil {
			return err
		}
		w, err := p.start()
		if err != nil {
			log.Printf("reload: %v; worker %d keeps serving", err, active.pid)
			failedState, failed = s, true
			return nil
		}
		log.Printf("reload: started worker %d", w.pid)
		pending, pendingState, pendingTimer = w, s, time.NewTimer(readyTimeout)
		return nil
	}
	giveUp := func(why string) {
		log.Printf("reload: worker %d %s; worker %d keeps serving until the files change again", pending.pid, why, active.pid)
		pending.proc.Kill()
		pendingTimer.Stop()
		failedState, failed = pendingState, true
		pending = nil
	}
	stopAll := func() {
		for _, w := range append([]*worker{active, pending}, keys(draining)...) {
			if w != nil {
				w.proc.Signal(syscall.SIGTERM)
			}
		}
	}

	for {
		var pendingReady, pendingDone <-chan struct{}
		var pendingTimeout <-chan time.Time
		if pending != nil {
			pendingReady, pendingDone, pendingTimeout = pending.ready, pending.done, pendingTimer.C
		}
		select {
		case s := <-sigs:
			if s == syscall.SIGHUP {
				if pending == nil {
					log.Printf("SIGHUP: reloading")
					if err := reload(p.state()); err != nil {
						stopAll()
						return err
					}
				}
				continue
			}
			log.Printf("%s: stopping; workers finish their downloads on their own", s)
			stopAll()
			return nil
		case <-tick.C:
			if err := p.checkSocket(); err != nil {
				stopAll()
				return err
			}
			if pending == nil {
				if s := p.state(); s != activeState && !(failed && s == failedState) {
					if err := reload(s); err != nil {
						stopAll()
						return err
					}
				}
			}
		case <-pendingReady:
			pendingTimer.Stop()
			old := active
			active, activeState, pending, failed = pending, pendingState, nil, false
			old.proc.Signal(syscall.SIGTERM)
			draining[old] = true
			go func() { <-old.done; drained <- old }()
			log.Printf("reload: worker %d serving; worker %d draining", active.pid, old.pid)
		case <-pendingDone:
			giveUp(fmt.Sprintf("exited before it was ready (%v)", pending.err))
		case <-pendingTimeout:
			giveUp(fmt.Sprintf("%v within %s", errNotReady, readyTimeout))
		case w := <-drained:
			delete(draining, w)
			log.Printf("worker %d finished draining", w.pid)
		case <-active.done:
			stopAll()
			return fmt.Errorf("worker %d exited (%v); stopping so the supervisor starts a fresh server", active.pid, active.err)
		}
	}
}

// fileState is what a reload watches: the config file and where self points.
type fileState struct {
	mod  time.Time
	size int64
	ino  uint64
	link string
}

func (p *parent) state() fileState {
	var s fileState
	if st, err := os.Stat(p.cfgPath); err == nil {
		s.mod, s.size = st.ModTime(), st.Size()
		s.ino = inode(st)
	}
	s.link, _ = os.Readlink(p.self) // empty when self isn't a link
	return s
}

// lockSocket locks <socket>.lock, so a second parent on the same socket
// fails instead of taking it over. Workers don't inherit the lock: Go opens
// files close-on-exec, and workers get only the fds the parent lists.
func lockSocket(sock string) (*os.File, error) {
	f, err := os.OpenFile(sock+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another zipstream-server already holds this socket (%s)", sock)
		}
		return nil, err
	}
	return f, nil
}

// checkSocket fails once the socket file is gone or is another file: nothing
// can reach us then, and a fresh parent binds a new one.
func (p *parent) checkSocket() error {
	if p.addr != "" {
		return nil
	}
	st, err := os.Stat(p.sock)
	if errors.Is(err, os.ErrNotExist) || (err == nil && inode(st) != p.sockIno) {
		return fmt.Errorf("socket %s was removed or replaced; stopping so the supervisor starts a fresh server", p.sock)
	}
	return nil
}

// applySocket applies the config's socket_mode to the socket we hold. A new
// socket path fails instead: moving the socket takes a new parent.
func (p *parent) applySocket() error {
	cfg, err := config.Load(p.cfgPath)
	if err != nil {
		return nil // the new worker fails on it too, and the reload reports why
	}
	if p.addr != "" || cfg.Listen != "" {
		if cfg.Listen != p.addr {
			return fmt.Errorf("the listen address moved from %q to %q; stopping so the supervisor starts a server on the new address", p.addr, cfg.Listen)
		}
		return nil
	}
	if cfg.Socket != p.sock {
		return fmt.Errorf("the socket moved from %s to %s; stopping so the supervisor starts a server on the new path", p.sock, cfg.Socket)
	}
	mode, err := cfg.Mode()
	if err != nil {
		return nil
	}
	if err := os.Chmod(p.sock, mode); err != nil {
		log.Printf("reload: %v", err)
	}
	return nil
}

func inode(st os.FileInfo) uint64 {
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		return uint64(sys.Ino)
	}
	return 0
}

func keys(m map[*worker]bool) []*worker {
	ws := make([]*worker, 0, len(m))
	for w := range m {
		ws = append(ws, w)
	}
	return ws
}

// spawner starts every worker from one locked OS thread that lives as long as
// the parent: on Linux, Pdeathsig fires when the starting thread exits, not
// the process.
func spawner(jobs chan func()) {
	runtime.LockOSThread()
	for job := range jobs {
		job()
	}
}

// start runs a worker from p.self. It doesn't wait for it to be ready.
func (p *parent) start() (*worker, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	argv := []string{p.self, "-worker", "-config", p.cfgPath}
	env := append(os.Environ(), parentEnv+"="+strconv.Itoa(os.Getpid()))
	var pid int
	done := make(chan error, 1)
	p.spawn <- func() {
		var serr error
		cerr := p.raw.Control(func(lfd uintptr) {
			pid, serr = syscall.ForkExec(p.path, argv, &syscall.ProcAttr{
				Env:   env,
				Files: []uintptr{0, 1, 2, lfd, w.Fd()}, // fds 3 and 4: listener, ready pipe
				Sys:   workerAttr(),
			})
		})
		if serr == nil {
			serr = cerr
		}
		done <- serr
	}
	err = <-done
	w.Close()
	if err != nil {
		r.Close()
		return nil, err
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		r.Close()
		return nil, err
	}
	wk := &worker{pid: pid, proc: proc, ready: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer r.Close()
		b := make([]byte, 1)
		if n, _ := r.Read(b); n == 1 {
			close(wk.ready)
		}
	}()
	go func() {
		st, err := proc.Wait()
		if err == nil && !st.Success() {
			err = errors.New(st.String())
		}
		wk.err = err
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
		w.proc.Kill()
		<-w.done
		return fmt.Errorf("worker %d %w within %s", w.pid, errNotReady, readyTimeout)
	}
}
