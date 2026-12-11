package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// These tests run the real binary: a parent process and its workers.

var binDir string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "zlbin")
	if err != nil {
		panic(err)
	}
	binDir = dir
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

var builds sync.Map // build name -> path

// binary builds the server once per build name.
func binary(t *testing.T, name string) string {
	t.Helper()
	if p, ok := builds.Load(name); ok {
		return p.(string)
	}
	p := filepath.Join(binDir, "zipstream-local-"+name)
	if out, err := exec.Command("go", "build", "-ldflags", "-X main.build="+name, "-o", p, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	builds.Store(name, p)
	return p
}

const bigSize = 8 << 20

type rig struct {
	t      *testing.T
	dir    string // short, for the socket
	sock   string
	cfg    string
	root   string
	big    []byte
	secret string
	cmd    *exec.Cmd
	log    *logFile
	exited chan struct{}
	err    error
	client *http.Client
}

// logFile is where the parent and its workers write. A file, not a pipe:
// workers inherit it, and a pipe would hold cmd.Wait open until they exit.
type logFile struct{ f *os.File }

func (l *logFile) String() string {
	b, _ := os.ReadFile(l.f.Name())
	return string(b)
}

// newRig writes a config and a big source file, but doesn't start anything.
func newRig(t *testing.T) *rig {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "zs") // macOS caps socket paths at 104 bytes
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, dir: dir, sock: filepath.Join(dir, "s.sock"), cfg: filepath.Join(dir, "config.json"), root: filepath.Join(dir, "root"), secret: "s1"}
	os.Mkdir(r.root, 0o755)
	r.big = make([]byte, bigSize)
	rand.Read(r.big)
	os.WriteFile(filepath.Join(r.root, "big.bin"), r.big, 0o644)
	r.writeConfig(r.secret)
	r.client = &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", r.sock)
		},
	}}
	t.Cleanup(func() {
		if r.cmd != nil && r.cmd.Process != nil {
			r.cmd.Process.Kill()
		}
		// Workers left draining get SIGTERM; give them a moment, then clean up.
		os.RemoveAll(dir)
		if t.Failed() && r.log != nil {
			t.Logf("server log:\n%s", r.log.String())
		}
	})
	return r
}

func (r *rig) writeConfig(secret string) {
	b, _ := json.Marshal(map[string]any{
		"socket": r.sock, "socket_mode": "0600", "pending_dir": filepath.Join(r.dir, "pending"),
		"apps": []map[string]any{{"key": "app1", "secret": secret, "allowed_roots": []string{r.root}}},
	})
	tmp := r.cfg + ".tmp"
	os.WriteFile(tmp, b, 0o600)
	os.Rename(tmp, r.cfg)
}

// start runs the parent from path (a binary or a link to one) and waits for health.
func (r *rig) start(path string) {
	r.t.Helper()
	f, err := os.CreateTemp(r.dir, "log")
	if err != nil {
		r.t.Fatal(err)
	}
	r.log = &logFile{f}
	r.cmd = exec.Command(path, "-config", r.cfg)
	r.cmd.Stdout, r.cmd.Stderr = f, f
	r.exited = make(chan struct{})
	if err := r.cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	go func() { r.err = r.cmd.Wait(); close(r.exited) }()
	r.waitFor("health", func() bool { _, err := r.health(); return err == nil })
}

func (r *rig) waitFor(what string, ok func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type healthReply struct {
	Build      string `json:"build"`
	StartedAt  string `json:"started_at"`
	ConfigHash string `json:"config_hash"`
	Active     int    `json:"active"`
	PID        int    `json:"pid"`
}

func (r *rig) health() (healthReply, error) {
	var h healthReply
	res, err := r.client.Get("http://z/health")
	if err != nil {
		return h, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return h, fmt.Errorf("status %d", res.StatusCode)
	}
	return h, json.NewDecoder(res.Body).Decode(&h)
}

func (r *rig) mustHealth() healthReply {
	r.t.Helper()
	h, err := r.health()
	if err != nil {
		r.t.Fatal(err)
	}
	return h
}

// create hands off a one-file zip of the big file and returns its id.
func (r *rig) create(secret string) (string, error) {
	body, _ := json.Marshal(map[string]any{"v": 1, "key": "app1", "name": "big.zip",
		"files": []map[string]any{{"name": "big.bin", "path": filepath.Join(r.root, "big.bin")}}})
	req, _ := http.NewRequest("POST", "http://z/zips", bytes.NewReader(body))
	ts := time.Now().Unix()
	req.Header.Set(protocol.HeaderTimestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(protocol.HeaderSignature, protocol.Sign([]byte(secret), ts, body))
	res, err := r.client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != 201 {
		b, _ := io.ReadAll(res.Body)
		return "", fmt.Errorf("create %d %s", res.StatusCode, b)
	}
	var reply protocol.Reply
	return reply.ID, json.NewDecoder(res.Body).Decode(&reply)
}

func (r *rig) mustCreate() string {
	r.t.Helper()
	id, err := r.create(r.secret)
	if err != nil {
		r.t.Fatal(err)
	}
	return id
}

// download is a GET whose body the test reads when it chooses.
type download struct {
	res  *http.Response
	head []byte
}

// startDownload reads the first 64 KiB and stops, so the zip stays in flight.
func (r *rig) startDownload(id string) *download {
	r.t.Helper()
	res, err := r.client.Get("http://z/zips/" + id)
	if err != nil {
		r.t.Fatal(err)
	}
	if res.StatusCode != 200 {
		r.t.Fatalf("download status %d", res.StatusCode)
	}
	head := make([]byte, 64<<10)
	if _, err := io.ReadFull(res.Body, head); err != nil {
		r.t.Fatal(err)
	}
	return &download{res: res, head: head}
}

// finish reads the rest and checks the zip holds the big file intact.
func (r *rig) finish(d *download) {
	r.t.Helper()
	rest, err := io.ReadAll(d.res.Body)
	d.res.Body.Close()
	if err != nil {
		r.t.Fatalf("download cut off: %v", err)
	}
	r.checkZip(append(d.head, rest...), d.res.ContentLength)
}

func (r *rig) checkZip(b []byte, want int64) {
	r.t.Helper()
	if int64(len(b)) != want {
		r.t.Fatalf("got %d bytes, Content-Length %d", len(b), want)
	}
	zr, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		r.t.Fatal(err)
	}
	f, err := zr.File[0].Open()
	if err != nil {
		r.t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(got, r.big) {
		r.t.Fatalf("file content differs (err %v)", err)
	}
}

// fullDownload creates and downloads one zip.
func (r *rig) fullDownload(secret string) error {
	id, err := r.create(secret)
	if err != nil {
		return err
	}
	res, err := r.client.Get("http://z/zips/" + id)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("download %d", res.StatusCode)
	}
	n, err := io.Copy(io.Discard, res.Body)
	if err != nil {
		return err
	}
	if n != res.ContentLength {
		return fmt.Errorf("got %d of %d bytes", n, res.ContentLength)
	}
	return nil
}

func alive(pid int) bool {
	return pid > 1 && syscall.Kill(pid, 0) == nil
}

// signal refuses pid 0 or 1: kill(0) would signal the test's own group.
func (r *rig) signal(pid int, sig syscall.Signal) {
	r.t.Helper()
	if pid <= 1 {
		r.t.Fatalf("refusing to signal pid %d", pid)
	}
	syscall.Kill(pid, sig)
}

func (r *rig) waitGone(pid int) {
	r.t.Helper()
	r.waitFor(fmt.Sprintf("pid %d to exit", pid), func() bool { return !alive(pid) })
}

func (r *rig) waitExit(within time.Duration) int {
	r.t.Helper()
	select {
	case <-r.exited:
	case <-time.After(within):
		r.t.Fatalf("parent still running after %s", within)
	}
	var ee *exec.ExitError
	if errors.As(r.err, &ee) {
		return ee.ExitCode()
	}
	return 0
}

func TestParentServesThroughWorker(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	h := r.mustHealth()
	if h.Build != "vtest" || h.PID == 0 || h.PID == r.cmd.Process.Pid {
		t.Fatalf("health %+v (parent %d)", h, r.cmd.Process.Pid)
	}
	if err := r.fullDownload(r.secret); err != nil {
		t.Fatal(err)
	}
	st, _ := os.Stat(r.sock)
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode %o", st.Mode().Perm())
	}
}

func TestParentStopLeavesDownloadRunning(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())

	r.cmd.Process.Signal(syscall.SIGTERM)
	if code := r.waitExit(time.Second); code != 0 {
		t.Fatalf("parent exit %d", code)
	}
	// A daemon stop on Linux sends more: Pdeathsig, and the whole group with
	// stopasgroup. None of them may cut the download off.
	r.signal(worker, syscall.SIGTERM)
	r.signal(worker, syscall.SIGTERM)
	time.Sleep(200 * time.Millisecond)
	if !alive(worker) {
		t.Fatal("worker died on a repeated SIGTERM")
	}
	r.finish(d)
	r.waitGone(worker)
}

func TestParentKillDrainsWorkers(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())

	r.cmd.Process.Kill()
	r.waitExit(time.Second)
	time.Sleep(1500 * time.Millisecond) // past the worker's parent check
	r.finish(d)
	r.waitGone(worker)
}

func TestWorkerCrashStopsParent(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	r.signal(r.mustHealth().PID, syscall.SIGKILL)
	if code := r.waitExit(2 * time.Second); code != 1 {
		t.Fatalf("parent exit %d, want 1", code)
	}
	if !strings.Contains(r.log.String(), "exited") {
		t.Fatalf("log doesn't say the worker exited:\n%s", r.log.String())
	}
}

func TestParentRemovesStaleSocket(t *testing.T) {
	r := newRig(t)
	os.WriteFile(r.sock, nil, 0o600)
	r.start(binary(t, "vtest"))
}
