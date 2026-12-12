// Command zipstream-local serves zip hand-offs from Laravel apps on the same
// box, behind nginx's X-Accel-Redirect, over a Unix socket.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/stechstudio/zipstream-server/internal/callback"
	"github.com/stechstudio/zipstream-server/internal/config"
	"github.com/stechstudio/zipstream-server/internal/fetch"
	"github.com/stechstudio/zipstream-server/internal/guard"
	"github.com/stechstudio/zipstream-server/internal/server"
	"github.com/stechstudio/zipstream-server/internal/store"
	"github.com/stechstudio/zipstream-server/internal/zip"
)

// build is set at release time with -ldflags "-X main.build=v1.2.3".
var build = "dev"

const (
	unusedTTL     = 60 * time.Second
	drainDeadline = 30 * time.Minute
)

func main() {
	path := flag.String("config", "/etc/zipstream/config.json", "config file")
	version := flag.Bool("version", false, "print the build and exit")
	worker := flag.Bool("worker", false, "internal: serve on fd 3 for a parent process")
	flag.Parse()
	if *version {
		fmt.Println(build)
		return
	}
	// A daemon manager such as supervisor closes its end of our log pipe when
	// the parent exits, while workers may still be draining. Writing a log
	// line there must fail quietly, not kill a worker before its callbacks.
	signal.Ignore(syscall.SIGPIPE)
	var err error
	if *worker {
		log.SetPrefix(fmt.Sprintf("[worker %d %s] ", os.Getpid(), build))
		err = runWorker(*path)
	} else {
		log.SetPrefix(fmt.Sprintf("[parent %d %s] ", os.Getpid(), build))
		err = runParent(os.Args[0], *path)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func newServer(cfg config.Config, build string) (*server.Server, error) {
	client := &http.Client{Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64, // reuse TLS connections to S3 across files
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}}
	callbacks := &http.Client{Timeout: 10 * time.Second}
	if cfg.Service() {
		// Every outgoing connection goes through the private-address check:
		// files, size lookups, uploads and callbacks.
		client = &http.Client{Transport: guard.Transport(cfg.AllowPrivateAddresses)}
		callbacks = &http.Client{Timeout: 10 * time.Second, Transport: guard.Transport(cfg.AllowPrivateAddresses)}
		if cfg.AllowPrivateAddresses {
			log.Printf("warning: allow_private_addresses is on, so apps can make this server reach private addresses; use it only for tests")
		}
	}
	apps := map[string]server.App{}
	for _, a := range cfg.Apps {
		apps[a.Key] = server.App{Key: a.Key, Secret: []byte(a.Secret), AllowedRoots: a.AllowedRoots}
	}
	var st store.Store = store.NewMemory(time.Now)
	if cfg.PendingDir != "" {
		d, err := store.NewDir(cfg.PendingDir, time.Now)
		if err != nil {
			return nil, err
		}
		st = d
	}
	return &server.Server{
		Apps:     apps,
		Store:    st,
		Fetch:    &fetch.Fetcher{Client: client},
		Callback: &callback.Sender{Client: callbacks},
		Put:      client,
		TTL:      unusedTTL,
		Prefetch: zip.Prefetch{Depth: cfg.Prefetch.Depth, Budget: int64(cfg.Prefetch.BudgetMB) << 20},
		Now:      time.Now,
		Build:    build,
		Service:  cfg.Service(),

		Started:    time.Now(),
		ConfigHash: cfg.Hash,
	}, nil
}

// serve answers on ln until ctx ends, then stops accepting and lets downloads
// in flight finish for up to drainDeadline. ready is called once serving.
func serve(ctx context.Context, cfg config.Config, build string, ln net.Listener, ready func()) error {
	zs, err := newServer(cfg, build)
	if err != nil {
		ln.Close()
		return err
	}
	// Count connections so the drain can wait for them by hand. Shutdown would
	// drop a request whose bytes are still arriving, and nginx would answer 502.
	var conns sync.WaitGroup
	srv := &http.Server{Handler: zs.Routes(), ReadHeaderTimeout: 10 * time.Second,
		ConnState: func(_ net.Conn, st http.ConnState) {
			switch st {
			case http.StateNew:
				conns.Add(1)
			case http.StateClosed, http.StateHijacked:
				conns.Done()
			}
		}}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	log.Printf("serving on %s (%d apps)", cfg.Address(), len(cfg.Apps))
	ready()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Printf("draining; waiting up to %s for downloads in flight", drainDeadline)
	if !cfg.Service() {
		// Draining files are for the app's zipstream:status, which only runs
		// beside a local server. A service box's log shows the drain.
		defer reportDraining(cfg.Socket, zs.Active)()
	}
	sctx, cancel := context.WithTimeout(context.Background(), drainDeadline)
	defer cancel()
	// Each open connection answers its current request, then closes. Serve
	// runs the StateNew hook before it returns, so every connection is counted.
	srv.SetKeepAlivesEnabled(false)
	ln.Close()
	<-errc
	closed := make(chan struct{})
	go func() { conns.Wait(); close(closed) }()
	select {
	case <-closed:
	case <-sctx.Done():
		srv.Close()
		return sctx.Err()
	}
	if err := zs.WaitCallbacks(sctx); err != nil {
		return err
	}
	log.Printf("drained")
	return nil
}

// bindRetry is how long a parent waits for a TCP port that a dying parent's
// workers still hold: they let it go once they notice and start draining.
const bindRetry = 5 * time.Second

// listen binds the server's address: a TCP port in service mode, else the socket.
func listen(cfg config.Config) (net.Listener, error) {
	if cfg.Service() {
		return listenTCP(cfg.Listen)
	}
	return listenUnix(cfg)
}

func listenTCP(addr string) (net.Listener, error) {
	deadline := time.Now().Add(bindRetry)
	for {
		ln, err := net.Listen("tcp", addr)
		if err == nil || !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			return ln, err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// listenUnix binds the socket, replacing a stale file a crash left behind.
func listenUnix(cfg config.Config) (*net.UnixListener, error) {
	mode, err := cfg.Mode()
	if err != nil {
		return nil, err
	}
	if err := os.Remove(cfg.Socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: cfg.Socket, Net: "unix"})
	if err != nil {
		return nil, err
	}
	// Workers share this socket and may outlive us, so closing it must leave
	// the file in place. The next parent removes it as stale.
	ln.SetUnlinkOnClose(false)
	if err := os.Chmod(cfg.Socket, mode); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}
