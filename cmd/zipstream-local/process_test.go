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
	"net/http/httptest"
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
	t        *testing.T
	dir      string // short, for the socket
	sock     string
	cfg      string
	root     string
	big      []byte
	secret   string
	cmd      *exec.Cmd
	log      *logFile
	exited   chan struct{}
	err      error
	client   *http.Client
	callback string // the callback URL zips are created with, if any
	cache    any    // the cache target zips are created with, if any
	mode     string // socket_mode in the config; 0600 when empty
	listen   string // service mode: the TCP address, in place of the socket
	src      string // service mode: a URL serving the big file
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
		if t.Failed() && r.log != nil {
			t.Logf("server log:\n%s", r.log.String())
		}
		os.RemoveAll(dir)
	})
	return r
}

func (r *rig) writeConfig(secret string) {
	mode := r.mode
	if mode == "" {
		mode = "0600"
	}
	cfg := map[string]any{
		"socket": r.sock, "socket_mode": mode, "pending_dir": filepath.Join(r.dir, "pending"),
		"apps": []map[string]any{{"key": "app1", "secret": secret, "allowed_roots": []string{r.root}}},
	}
	if r.listen != "" {
		cfg = map[string]any{"listen": r.listen, "allow_private_addresses": true, "pending_dir": filepath.Join(r.dir, "pending"),
			"apps": []map[string]any{{"key": "app1", "secret": secret}}}
	}
	b, _ := json.Marshal(cfg)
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
	r.startWithOutput(path, f)
}

// startWithOutput runs the parent writing to out, and waits for health.
func (r *rig) startWithOutput(path string, out *os.File) {
	r.t.Helper()
	r.cmd = exec.Command(path, "-config", r.cfg)
	r.cmd.Stdout, r.cmd.Stderr = out, out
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
	list := map[string]any{"v": 1, "key": "app1", "name": "big.zip", "callback": r.callback,
		"files": []map[string]any{{"name": "big.bin", "path": filepath.Join(r.root, "big.bin")}}}
	if r.src != "" {
		list["files"] = []map[string]any{{"name": "big.bin", "url": r.src}}
	}
	if r.cache != nil {
		list["cache"] = r.cache
	}
	body, _ := json.Marshal(list)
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

// A stream still writing a cache after its visitor left is a download in
// progress: a stopping server must let it finish.
func TestParentStopFinishesACacheWhoseVisitorLeft(t *testing.T) {
	release := make(chan struct{})
	uploaded := make(chan []byte, 1)
	put := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		<-release
		b, _ := io.ReadAll(req.Body)
		uploaded <- b
	}))
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer put.Close()
	defer unblock() // a handler still waiting would hold put.Close forever
	r := newRig(t)
	r.cache = map[string]any{"url": put.URL + "/big.zip"}
	r.start(binary(t, "vtest"))
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())
	d.res.Body.Close()

	r.cmd.Process.Signal(syscall.SIGTERM)
	if code := r.waitExit(time.Second); code != 0 {
		t.Fatalf("parent exit %d", code)
	}
	time.Sleep(300 * time.Millisecond)
	if !alive(worker) {
		t.Fatal("worker exited with the cache unfinished")
	}
	unblock()
	select {
	case b := <-uploaded:
		r.checkZip(b, d.res.ContentLength)
	case <-time.After(10 * time.Second):
		t.Fatal("the cache upload never finished")
	}
	r.waitGone(worker)
}

// Supervisor closes its end of the log pipe once the parent exits. A
// draining worker must not die writing its log there, before the callback.
func TestDrainingWorkerSurvivesAClosedLogPipe(t *testing.T) {
	r := newRig(t)
	callbacks := make(chan protocol.Callback, 1)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var cb protocol.Callback
		json.NewDecoder(req.Body).Decode(&cb)
		callbacks <- cb
	}))
	defer app.Close()
	r.callback = app.URL

	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	r.startWithOutput(binary(t, "vtest"), pw)
	pw.Close()
	go io.Copy(io.Discard, pr)
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())

	r.cmd.Process.Signal(syscall.SIGTERM)
	r.waitExit(time.Second)
	pr.Close()
	r.finish(d)

	select {
	case cb := <-callbacks:
		if cb.Status != protocol.StatusCompleted {
			t.Fatalf("callback status %q", cb.Status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no callback: the worker died writing to the closed log pipe")
	}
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

// link points r.dir/current at target, atomically, as zipstream:install does.
func (r *rig) link(target string) string {
	r.t.Helper()
	cur := filepath.Join(r.dir, "current")
	tmp := cur + ".tmp"
	os.Remove(tmp)
	if err := os.Symlink(target, tmp); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Rename(tmp, cur); err != nil {
		r.t.Fatal(err)
	}
	return cur
}

// touch moves the config's modification time, as zipstream:reload does.
func (r *rig) touch() {
	b, _ := os.ReadFile(r.cfg)
	tmp := r.cfg + ".tmp"
	os.WriteFile(tmp, b, 0o600)
	os.Rename(tmp, r.cfg)
}

func (r *rig) waitNewWorker(old healthReply) healthReply {
	r.t.Helper()
	var h healthReply
	r.waitFor("a new worker", func() bool {
		var err error
		h, err = r.health()
		return err == nil && h.PID != old.PID
	})
	return h
}

func TestReloadOnConfigTouch(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	r.touch()
	h := r.waitNewWorker(old)
	if h.StartedAt == old.StartedAt {
		t.Fatalf("started_at unchanged: %+v", h)
	}
	r.waitGone(old.PID)
	// The old worker closing its listener must leave the socket working.
	if err := r.fullDownload(r.secret); err != nil {
		t.Fatal(err)
	}
}

func TestReloadOnCurrentSwap(t *testing.T) {
	r := newRig(t)
	next := binary(t, "vnext")
	r.start(r.link(binary(t, "vtest")))
	old := r.mustHealth()
	r.link(next)
	if h := r.waitNewWorker(old); h.Build != "vnext" {
		t.Fatalf("build %q", h.Build)
	}
}

func TestReloadUnderLoad(t *testing.T) {
	r := newRig(t)
	next := binary(t, "vnext")
	first := binary(t, "vtest")
	r.start(r.link(first))

	stop := make(chan struct{})
	var mu sync.Mutex
	var failures []error
	runs := 0
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := r.fullDownload(r.secret)
				mu.Lock()
				runs++
				if err != nil {
					failures = append(failures, err)
				}
				mu.Unlock()
			}
		}()
	}
	for _, target := range []string{next, first, next} {
		old := r.mustHealth()
		r.link(target)
		r.waitNewWorker(old)
		time.Sleep(300 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	if len(failures) > 0 || runs < 10 {
		t.Fatalf("%d runs, failures: %v", runs, failures)
	}
}

func TestReloadKeepsDownloadAndOldLinks(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	d := r.startDownload(r.mustCreate())
	id := r.mustCreate() // handed out by the old worker
	r.touch()
	r.waitNewWorker(old)

	res, err := r.client.Get("http://z/zips/" + id)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("old link: %d %v", res.StatusCode, err)
	}
	r.checkZip(b, res.ContentLength)
	r.finish(d)
	r.waitGone(old.PID)
}

func TestFailedReloadKeepsOldWorker(t *testing.T) {
	r := newRig(t)
	r.start(r.link(binary(t, "vtest")))
	old := r.mustHealth()
	broken := filepath.Join(r.dir, "broken")
	os.WriteFile(broken, []byte("#!/bin/sh\necho broken >&2\nexit 1\n"), 0o755)
	r.link(broken)
	time.Sleep(3500 * time.Millisecond)
	h := r.mustHealth()
	if h.PID != old.PID || h.Build != "vtest" {
		t.Fatalf("old worker replaced: %+v", h)
	}
	if n := strings.Count(r.log.String(), "broken"); n != 1 {
		t.Fatalf("broken worker started %d times:\n%s", n, r.log.String())
	}
	// A later change is tried again.
	r.link(binary(t, "vnext"))
	if h := r.waitNewWorker(old); h.Build != "vnext" {
		t.Fatalf("build %q", h.Build)
	}
}

func TestSighupReloads(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	r.signal(r.cmd.Process.Pid, syscall.SIGHUP)
	r.waitNewWorker(old)
}

func TestChangedSecretTakesEffect(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	r.writeConfig("s2")
	r.waitNewWorker(old)
	if _, err := r.create("s2"); err != nil {
		t.Fatalf("new secret refused: %v", err)
	}
	if _, err := r.create("s1"); err == nil {
		t.Fatal("old secret still accepted")
	}
}

// A second parent on the same config, say a manual run beside the daemon,
// must not take the socket from the running one.
func TestSecondParentRefusesTheSocket(t *testing.T) {
	r := newRig(t)
	bin := binary(t, "vtest")
	r.start(bin)
	first := r.mustHealth().PID
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, "-config", r.cfg).CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 1 {
		t.Fatalf("second parent: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "another zipstream-server already holds this socket") {
		t.Fatalf("output:\n%s", out)
	}
	if h := r.mustHealth(); h.PID != first {
		t.Fatalf("socket served by worker %d, not %d", h.PID, first)
	}
}

// Nothing can reach a parent whose socket file is gone, so it stops and the
// supervisor starts one that binds a fresh socket.
func TestParentStopsWhenItsSocketIsGone(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	os.Remove(r.sock)
	if code := r.waitExit(3 * time.Second); code != 1 {
		t.Fatalf("parent exit %d, want 1", code)
	}
	if !strings.Contains(r.log.String(), "was removed or replaced") {
		t.Fatalf("log:\n%s", r.log.String())
	}
}

// A restart mid-download: the new parent takes the socket while the old
// worker finishes. Nothing the old processes hold may block the new parent.
func TestRestartServesWhileOldDownloadFinishes(t *testing.T) {
	r := newRig(t)
	bin := binary(t, "vtest")
	r.start(bin)
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())
	r.cmd.Process.Signal(syscall.SIGTERM)
	r.waitExit(time.Second)

	r.start(bin)
	if h := r.mustHealth(); h.PID == worker {
		t.Fatalf("old worker %d still answering", worker)
	}
	r.finish(d)
	r.waitGone(worker)
}

// A reload applies a new socket_mode, so changing who may connect needs no
// restart.
func TestReloadAppliesSocketMode(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	r.mode = "0660"
	r.writeConfig(r.secret)
	r.waitNewWorker(old)
	st, _ := os.Stat(r.sock)
	if st.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode %o, want 660", st.Mode().Perm())
	}
}

// Moving the socket takes a new parent: this one stops, and the supervisor
// starts one on the new path.
func TestParentStopsWhenTheSocketMoves(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	r.sock = filepath.Join(r.dir, "t.sock")
	r.writeConfig(r.secret)
	if code := r.waitExit(3 * time.Second); code != 1 {
		t.Fatalf("parent exit %d, want 1", code)
	}
	if !strings.Contains(r.log.String(), "the socket moved") {
		t.Fatalf("log:\n%s", r.log.String())
	}
}

// draining reads the file a draining worker keeps beside the socket: whether
// it exists, the downloads it reports, and whether its lock is still held.
func (r *rig) draining(pid int) (exists bool, count int, locked bool) {
	r.t.Helper()
	path := fmt.Sprintf("%s.draining.%d", r.sock, pid)
	f, err := os.Open(path)
	if err != nil {
		return false, 0, false
	}
	defer f.Close()
	b, _ := io.ReadAll(f)
	count, _ = strconv.Atoi(strings.TrimSpace(string(b)))
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		locked = true
	} else {
		syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	}
	return true, count, locked
}

func (r *rig) checkDraining(pid, want int) {
	r.t.Helper()
	r.waitFor(fmt.Sprintf("worker %d to report %d downloads", pid, want), func() bool {
		ok, n, locked := r.draining(pid)
		return ok && locked && n == want
	})
}

// A worker draining after a reload says how many downloads it still has, so
// zipstream:status can count them; the file goes when it's done.
func TestDrainingWorkerReportsItsDownloadsAfterReload(t *testing.T) {
	r := newRig(t)
	r.start(binary(t, "vtest"))
	old := r.mustHealth()
	d := r.startDownload(r.mustCreate())
	r.touch()
	r.waitNewWorker(old)
	r.checkDraining(old.PID, 1)
	r.finish(d)
	r.waitGone(old.PID)
	if ok, _, _ := r.draining(old.PID); ok {
		t.Fatal("draining file left behind")
	}
}

// After the parent stops, as on a supervisor restart, no process knows about
// the worker it left draining, so the worker must report itself.
func TestDrainingWorkerReportsItsDownloadsAfterRestart(t *testing.T) {
	r := newRig(t)
	bin := binary(t, "vtest")
	r.start(bin)
	worker := r.mustHealth().PID
	d := r.startDownload(r.mustCreate())
	r.cmd.Process.Signal(syscall.SIGTERM)
	r.waitExit(time.Second)
	r.start(bin)
	r.checkDraining(worker, 1)
	r.finish(d)
	r.waitGone(worker)
	if ok, _, _ := r.draining(worker); ok {
		t.Fatal("draining file left behind")
	}
}

// A worker killed mid-drain leaves its file unlocked; the next parent clears it.
func TestParentClearsStaleDrainingFiles(t *testing.T) {
	r := newRig(t)
	stale := r.sock + ".draining.99999"
	if err := os.WriteFile(stale, []byte("         3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.start(binary(t, "vtest"))
	r.mustHealth()
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale draining file kept: %v", err)
	}
}

// newServiceRig is a rig in service mode: the server listens on a TCP port and
// reads the big file from a URL.
func newServiceRig(t *testing.T) *rig {
	t.Helper()
	r := newRig(t)
	r.listen = freePort(t)
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.ServeContent(w, req, "big.bin", time.Time{}, bytes.NewReader(r.big))
	}))
	t.Cleanup(src.Close)
	r.src = src.URL
	r.writeConfig(r.secret)
	r.client = &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", r.listen)
		},
	}}
	return r
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// waitBuild waits for health to report build, the only way to tell workers
// apart in service mode, whose /health leaves out the pid.
func (r *rig) waitBuild(build string) {
	r.t.Helper()
	r.waitFor("build "+build, func() bool { h, err := r.health(); return err == nil && h.Build == build })
}

func TestServiceReloadKeepsDownload(t *testing.T) {
	r := newServiceRig(t)
	r.start(r.link(binary(t, "vtest")))
	if h := r.mustHealth(); h.Build != "vtest" || h.PID != 0 {
		t.Fatalf("health %+v", h)
	}
	d := r.startDownload(r.mustCreate())
	id := r.mustCreate() // handed out by the old worker
	r.link(binary(t, "vnext"))
	r.waitBuild("vnext")
	res, err := r.client.Get("http://z/zips/" + id)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("old link: %d %v", res.StatusCode, err)
	}
	r.checkZip(b, res.ContentLength)
	r.finish(d)
}

func TestSecondParentRefusesThePort(t *testing.T) {
	r := newServiceRig(t)
	bin := binary(t, "vtest")
	r.start(bin)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, "-config", r.cfg).CombinedOutput()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 1 {
		t.Fatalf("second parent: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "address already in use") {
		t.Fatalf("output:\n%s", out)
	}
	r.mustHealth()
}

// A parent killed outright leaves its worker holding the port until it
// notices and drains. A new parent started at once must wait for the port,
// not fail, and the old download must finish.
func TestParentRebindsWhileOldWorkerReleasesPort(t *testing.T) {
	r := newServiceRig(t)
	bin := binary(t, "vtest")
	r.start(bin)
	d := r.startDownload(r.mustCreate())
	r.cmd.Process.Kill()
	r.waitExit(time.Second)
	r.start(bin)
	r.mustHealth()
	if err := r.fullDownload(r.secret); err != nil {
		t.Fatal(err)
	}
	r.finish(d)
}

// The port may still be held for a moment by an old parent's workers, which
// let it go once they start draining. A new parent waits for it.
func TestParentWaitsForABusyPort(t *testing.T) {
	r := newServiceRig(t)
	held, err := net.Listen("tcp", r.listen)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(time.Second, func() { held.Close() })
	r.start(binary(t, "vtest"))
	r.mustHealth()
}
