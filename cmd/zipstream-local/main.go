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
	"syscall"
	"time"

	"github.com/stechstudio/zipstream-server/internal/callback"
	"github.com/stechstudio/zipstream-server/internal/config"
	"github.com/stechstudio/zipstream-server/internal/fetch"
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
	flag.Parse()
	if *version {
		fmt.Println(build)
		return
	}
	cfg, err := config.Load(*path)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx, cfg, build); err != nil {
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
		Callback: &callback.Sender{Client: &http.Client{Timeout: 10 * time.Second}},
		TTL:      unusedTTL,
		Prefetch: zip.Prefetch{Depth: cfg.Prefetch.Depth, Budget: int64(cfg.Prefetch.BudgetMB) << 20},
		Now:      time.Now,
		Build:    build,

		Started:    time.Now(),
		ConfigHash: cfg.Hash,
	}, nil
}

// run serves on the socket until ctx ends, then lets downloads in flight
// finish for up to drainDeadline.
func run(ctx context.Context, cfg config.Config, build string) error {
	mode, err := cfg.Mode()
	if err != nil {
		return err
	}
	if err := os.Remove(cfg.Socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ln, err := net.Listen("unix", cfg.Socket)
	if err != nil {
		return err
	}
	if err := os.Chmod(cfg.Socket, mode); err != nil {
		ln.Close()
		return err
	}
	zs, err := newServer(cfg, build)
	if err != nil {
		ln.Close()
		return err
	}
	srv := &http.Server{Handler: zs.Routes(), ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	log.Printf("zipstream-local %s listening on %s (%d apps)", build, cfg.Socket, len(cfg.Apps))

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Printf("shutting down; waiting up to %s for downloads in flight", drainDeadline)
	sctx, cancel := context.WithTimeout(context.Background(), drainDeadline)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	return zs.WaitCallbacks(sctx)
}
