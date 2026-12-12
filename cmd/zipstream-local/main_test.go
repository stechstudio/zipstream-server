package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/config"
	"github.com/stechstudio/zipstream-server/internal/guard"
	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// run is listen and serve in one process, as a worker does once its parent listens.
func run(ctx context.Context, cfg config.Config, build string) error {
	ln, err := listen(cfg)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, build, ln, func() {})
}

func TestRunServesOnSocket(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "zs") // short path: macOS caps socket paths at 104 bytes
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "z.sock")
	os.WriteFile(sock, nil, 0o600) // a stale file from a crash must not block startup
	cfg := config.Config{Socket: sock, SocketMode: "0660", Apps: []config.AppConfig{{Key: "a", Secret: "s"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "test") }()

	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	var res *http.Response
	var err error
	for i := 0; i < 50; i++ {
		if res, err = client.Get("http://zipstream/health"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("health: %v", err)
	}
	res.Body.Close()
	st, _ := os.Stat(sock)
	if st.Mode().Perm() != 0o660 {
		t.Fatalf("mode %o", st.Mode().Perm())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
	if _, err := client.Get("http://zipstream/health"); err == nil {
		t.Fatal("still serving after cancel")
	}
}

func TestRunServesOnTCP(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	cfg := config.Config{Listen: addr, Apps: []config.AppConfig{{Key: "a", Secret: "s"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "test") }()
	var res *http.Response
	var err error
	for i := 0; i < 50; i++ {
		if res, err = http.Get("http://" + addr + "/health"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	var h map[string]any
	json.NewDecoder(res.Body).Decode(&h)
	res.Body.Close()
	if len(h) != 2 || h["build"] != "test" {
		t.Fatalf("health %v", h)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}

func TestRunWaitsForCallbacks(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "zs")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "z.sock")
	var landed atomic.Bool
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		landed.Store(true)
		w.WriteHeader(204)
	}))
	defer cb.Close()

	cfg := config.Config{Socket: sock, SocketMode: "0600", Apps: []config.AppConfig{{Key: "a", Secret: "s"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "test") }()
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	for i := 0; i < 50; i++ {
		if res, err := client.Get("http://zipstream/health"); err == nil {
			res.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	body, _ := json.Marshal(map[string]any{"v": 1, "key": "a", "callback": cb.URL,
		"files": []map[string]any{{"name": "a.txt", "data": []byte("hi")}}})
	req, _ := http.NewRequest("POST", "http://zipstream/zips", bytes.NewReader(body))
	ts := time.Now().Unix()
	req.Header.Set(protocol.HeaderTimestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(protocol.HeaderSignature, protocol.Sign([]byte("s"), ts, body))
	res, err := client.Do(req)
	if err != nil || res.StatusCode != 201 {
		t.Fatalf("create: %v", err)
	}
	var reply protocol.Reply
	json.NewDecoder(res.Body).Decode(&reply)
	res.Body.Close()
	dl, err := client.Get("http://zipstream/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	io.ReadAll(dl.Body)
	dl.Body.Close()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
	if !landed.Load() {
		t.Fatal("run returned before the callback was sent")
	}
}

func TestVersionFlag(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "zl")
	if out, err := exec.Command("go", "build", "-ldflags", "-X main.build=v9.9.9", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	out, err := exec.Command(bin, "-version").Output()
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "v9.9.9\n" {
		t.Fatalf("got %q", out)
	}
}

// A request that is still arriving when the drain starts must still get its
// reply: nginx turns a dropped connection into a 502.
func TestDrainAnswersARequestStillArriving(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "zs")
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "z.sock")
	cfg := config.Config{Socket: sock, SocketMode: "0600", Apps: []config.AppConfig{{Key: "a", Secret: "s"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "test") }()

	var conn net.Conn
	var err error
	for i := 0; i < 50; i++ {
		if conn, err = net.Dial("unix", sock); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("GET /health HTTP/1.1\r\nHost: zipstream\r\n"))
	time.Sleep(100 * time.Millisecond)
	cancel()
	time.Sleep(100 * time.Millisecond)
	conn.Write([]byte("\r\n"))
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	reply, _ := io.ReadAll(conn)
	if !bytes.HasPrefix(reply, []byte("HTTP/1.1 200")) {
		t.Fatalf("got %q", reply)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}

// Every outgoing client in service mode must refuse private addresses: a file
// fetch or size lookup, an upload to a cache or save target, and a callback.
func TestServiceModeGuardsEveryOutgoingClient(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer target.Close()

	clients := func(cfg config.Config) map[string]*http.Client {
		s, err := newServer(cfg, "t")
		if err != nil {
			t.Fatal(err)
		}
		return map[string]*http.Client{"fetch": s.Fetch.Client, "put": s.Put, "callback": s.Callback.Client}
	}

	for name, c := range clients(config.Config{Listen: "127.0.0.1:0"}) {
		res, err := c.Get(target.URL)
		if err == nil {
			res.Body.Close()
		}
		if !errors.Is(err, guard.ErrBlocked) {
			t.Errorf("%s client reached loopback in service mode: %v", name, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("loopback server got %d requests", hits.Load())
	}

	for name, c := range clients(config.Config{Socket: "/tmp/unused.sock"}) {
		res, err := c.Get(target.URL)
		if err != nil {
			t.Errorf("%s client can't reach loopback in local mode: %v", name, err)
			continue
		}
		res.Body.Close()
	}
}
