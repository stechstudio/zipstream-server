package server

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/callback"
	"github.com/stechstudio/zipstream-server/internal/fetch"
	"github.com/stechstudio/zipstream-server/internal/protocol"
	"github.com/stechstudio/zipstream-server/internal/store"
	zw "github.com/stechstudio/zipstream-server/internal/zip"
)

var secret = []byte("test-secret")

type recorder struct {
	mu  sync.Mutex
	got []protocol.Callback
	ch  chan protocol.Callback
}

func newRecorder(t *testing.T) (*recorder, string) {
	r := &recorder{ch: make(chan protocol.Callback, 10)}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		if err := protocol.Verify(secret, req.Header.Get(protocol.HeaderTimestamp), req.Header.Get(protocol.HeaderSignature), body, time.Now()); err != nil {
			t.Errorf("callback signature: %v", err)
		}
		var cb protocol.Callback
		json.Unmarshal(body, &cb)
		r.ch <- cb
		w.WriteHeader(204)
	}))
	t.Cleanup(s.Close)
	return r, s.URL
}

func (r *recorder) wait(t *testing.T) protocol.Callback {
	t.Helper()
	select {
	case cb := <-r.ch:
		return cb
	case <-time.After(5 * time.Second):
		t.Fatal("no callback")
		return protocol.Callback{}
	}
}

func newServer(t *testing.T, root string) *httptest.Server {
	return newServerWith(t, root, store.NewMemory(time.Now))
}

func newServerWith(t *testing.T, root string, st store.Store) *httptest.Server {
	hs, _ := newServerAndStruct(t, root, st)
	return hs
}

func newServerAndStruct(t *testing.T, root string, st store.Store) (*httptest.Server, *Server) {
	s := &Server{
		Apps:     map[string]App{"app1": {Key: "app1", Secret: secret, AllowedRoots: []string{root}}},
		Store:    st,
		Fetch:    &fetch.Fetcher{Client: http.DefaultClient, Backoff: func(int) time.Duration { return 0 }},
		Callback: &callback.Sender{Client: http.DefaultClient, Backoff: func(int) time.Duration { return 0 }},
		TTL:      time.Minute,
		Prefetch: zw.Prefetch{Depth: 4, Budget: 1 << 20},
		Now:      time.Now,
		Build:    "test",
		Put:      http.DefaultClient,
	}
	hs := httptest.NewServer(s.Routes())
	t.Cleanup(hs.Close)
	return hs, s
}

func post(t *testing.T, base string, list any, key []byte) (*http.Response, []byte) {
	t.Helper()
	body, _ := json.Marshal(list)
	req, _ := http.NewRequest("POST", base+"/zips", bytes.NewReader(body))
	ts := time.Now().Unix()
	req.Header.Set(protocol.HeaderTimestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(protocol.HeaderSignature, protocol.Sign(key, ts, body))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	return res, b
}

func sources(t *testing.T) *httptest.Server {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/a":
			if r.Header.Get("Range") == "bytes=0-0" {
				w.Header().Set("Content-Range", "bytes 0-0/11")
				w.WriteHeader(206)
				w.Write([]byte("h"))
				return
			}
			w.Write([]byte("hello world"))
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func TestCreateAndDownload(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "b.txt"), []byte("from disk"), 0o644)
	src := sources(t)
	rec, cbURL := newRecorder(t)
	hs := newServer(t, root)

	res, body := post(t, hs.URL, map[string]any{
		"v": 1, "key": "app1", "name": "photos.zip", "comment": "zc",
		"files": []map[string]any{
			{"name": "a.txt", "url": src.URL + "/a", "comment": "first"},
			{"name": "dir/b.txt", "path": filepath.Join(root, "b.txt")},
			{"name": "c.txt", "data": []byte("inline")},
		},
		"directories": []string{"empty/"},
		"callback":    cbURL,
	}, secret)
	if res.StatusCode != 201 {
		t.Fatalf("create %d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	if len(reply.ID) != 32 || len(reply.Sizes) != 3 || reply.Sizes[0] != 11 || reply.Sizes[1] != 9 || reply.Sizes[2] != 6 {
		t.Fatalf("reply %+v", reply)
	}

	dl, err := http.Get(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	zipBytes, _ := io.ReadAll(dl.Body)
	dl.Body.Close()
	if dl.StatusCode != 200 || dl.Header.Get("Content-Type") != "application/zip" {
		t.Fatalf("download %d %v", dl.StatusCode, dl.Header)
	}
	if dl.Header.Get("Content-Disposition") != "attachment; filename*=UTF-8''photos.zip" ||
		dl.Header.Get("X-Zipstream-Server") != "test" || dl.Header.Get("X-Accel-Buffering") != "no" ||
		dl.Header.Get("Pragma") != "public" || dl.Header.Get("Cache-Control") != "public, must-revalidate" ||
		dl.Header.Get("Content-Transfer-Encoding") != "binary" {
		t.Fatalf("headers %v", dl.Header)
	}
	if dl.ContentLength != reply.Size || int64(len(zipBytes)) != reply.Size {
		t.Fatalf("length %d, body %d, reply %d", dl.ContentLength, len(zipBytes), reply.Size)
	}
	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a.txt": "hello world", "dir/b.txt": "from disk", "c.txt": "inline", "empty/": ""}
	for i, name := range []string{"a.txt", "dir/b.txt", "c.txt", "empty/"} {
		f := zr.File[i]
		rc, _ := f.Open()
		b, err := io.ReadAll(rc)
		if f.Name != name || err != nil || string(b) != want[name] {
			t.Fatalf("entry %d: %q %q %v", i, f.Name, b, err)
		}
	}
	if zr.File[0].Comment != "first" || zr.Comment != "zc" {
		t.Fatal("comments lost")
	}
	cb := rec.wait(t)
	if cb.ID != reply.ID || cb.Status != protocol.StatusCompleted || cb.Bytes != int64(len(zipBytes)) || cb.Error != nil {
		t.Fatalf("callback %+v", cb)
	}
}

func TestDownloadIsOneTime(t *testing.T) {
	hs := newServer(t, t.TempDir())
	_, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "files": []map[string]any{{"name": "a", "data": []byte("x")}}}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	first, _ := http.Get(hs.URL + "/zips/" + reply.ID)
	io.Copy(io.Discard, first.Body)
	first.Body.Close()
	second, _ := http.Get(hs.URL + "/zips/" + reply.ID)
	second.Body.Close()
	if first.StatusCode != 200 || second.StatusCode != 404 {
		t.Fatalf("got %d then %d", first.StatusCode, second.StatusCode)
	}
}

func TestRefusals(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "x.txt")
	os.WriteFile(outside, []byte("x"), 0o644)
	src := sources(t)
	hs := newServer(t, root)
	one := func(f map[string]any) []map[string]any { return []map[string]any{f} }
	cases := []struct {
		name   string
		list   map[string]any
		key    []byte
		status int
		code   string
	}{
		{"unknown key", map[string]any{"v": 1, "key": "nope", "files": one(map[string]any{"name": "a", "data": []byte("x")})}, secret, 401, protocol.CodeUnknownKey},
		{"bad signature", map[string]any{"v": 1, "key": "app1", "files": one(map[string]any{"name": "a", "data": []byte("x")})}, []byte("wrong"), 401, protocol.CodeBadSignature},
		{"outside roots", map[string]any{"v": 1, "key": "app1", "files": one(map[string]any{"name": "a", "path": outside})}, secret, 422, protocol.CodeBadPath},
		{"size unknown", map[string]any{"v": 1, "key": "app1", "files": one(map[string]any{"name": "a", "url": src.URL + "/missing"})}, secret, 422, protocol.CodeSizeUnknown},
		{"unknown field", map[string]any{"v": 1, "key": "app1", "files": one(map[string]any{"name": "a", "data": []byte("x")}), "target": "s3"}, secret, 422, protocol.CodeUnknownField},
	}
	for _, c := range cases {
		res, body := post(t, hs.URL, c.list, c.key)
		var e struct{ Error, Message string }
		json.Unmarshal(body, &e)
		if res.StatusCode != c.status || e.Error != c.code || e.Message == "" {
			t.Errorf("%s: %d %s", c.name, res.StatusCode, body)
		}
	}
}

func TestClientDisconnectSendsCancelled(t *testing.T) {
	sourceClosed := make(chan struct{})
	sourceStarted := make(chan struct{})
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(10<<20))
		w.Write(make([]byte, 1024))
		w.(http.Flusher).Flush()
		close(sourceStarted)
		<-r.Context().Done()
		close(sourceClosed)
	}))
	defer src.Close()
	rec, cbURL := newRecorder(t)
	hs := newServer(t, t.TempDir())
	_, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "big", "url": src.URL, "size": 10 << 20}}}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", hs.URL+"/zips/"+reply.ID, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	<-sourceStarted // mid-file: the source has sent 1 KB of 10 MB
	cancel()
	res.Body.Close()

	cb := rec.wait(t)
	if cb.Status != protocol.StatusCancelled {
		t.Fatalf("callback %+v", cb)
	}
	select {
	case <-sourceClosed:
	case <-time.After(5 * time.Second):
		t.Fatal("source request left open")
	}
}

func TestSourceFailureSendsFailed(t *testing.T) {
	src := sources(t)
	rec, cbURL := newRecorder(t)
	hs := newServer(t, t.TempDir())
	_, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{
			{"name": "a", "url": src.URL + "/a", "size": 11},
			{"name": "b", "url": src.URL + "/gone", "size": 5},
		}}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	res, err := http.Get(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if int64(len(got)) >= reply.Size {
		t.Fatal("failed download was not cut short")
	}
	cb := rec.wait(t)
	if cb.Status != protocol.StatusFailed || cb.Error == nil || *cb.Error == "" {
		t.Fatalf("callback %+v", cb)
	}
}

func TestHealth(t *testing.T) {
	hs := newServer(t, t.TempDir())
	res, err := http.Get(hs.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	var h struct {
		Versions []int
		Build    string
	}
	json.NewDecoder(res.Body).Decode(&h)
	if res.StatusCode != 200 || len(h.Versions) != 1 || h.Versions[0] != 1 || h.Build != "test" {
		t.Fatalf("%d %+v", res.StatusCode, h)
	}
}

// The customer's download must finish when the last byte is written, not when the
// app answers the callback: a slow or down app must never hold a finished zip open.
func TestDownloadCompletesBeforeCallback(t *testing.T) {
	release := make(chan struct{})
	called := make(chan struct{}, 1)
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called <- struct{}{}
		<-release
		w.WriteHeader(204)
	}))
	t.Cleanup(cb.Close)
	hs := newServer(t, t.TempDir())
	t.Cleanup(func() { close(release) }) // runs first, so hs.Close isn't stuck behind the callback

	res, body := post(t, hs.URL, map[string]any{
		"v": 1, "key": "app1", "name": "small.zip",
		"files":    []map[string]any{{"name": "a.txt", "data": []byte("tiny")}},
		"callback": cb.URL,
	}, secret)
	if res.StatusCode != 201 {
		t.Fatalf("create %d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)

	got := make(chan error, 1)
	go func() {
		dl, err := http.Get(hs.URL + "/zips/" + reply.ID)
		if err != nil {
			got <- err
			return
		}
		defer dl.Body.Close()
		b, err := io.ReadAll(dl.Body)
		if err == nil && int64(len(b)) != reply.Size {
			err = io.ErrUnexpectedEOF
		}
		got <- err
	}()

	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("download held open while the callback was pending")
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("callback never sent")
	}
}

func TestFailedDownloadClosesBeforeCallback(t *testing.T) {
	release := make(chan struct{})
	called := make(chan struct{}, 1)
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called <- struct{}{}
		<-release
		w.WriteHeader(204)
	}))
	t.Cleanup(cb.Close)
	src := sources(t)
	hs := newServer(t, t.TempDir())
	t.Cleanup(func() { close(release) })

	_, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cb.URL,
		"files": []map[string]any{{"name": "b", "url": src.URL + "/gone", "size": 5}}}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)

	got := make(chan struct{})
	go func() {
		defer close(got)
		if dl, err := http.Get(hs.URL + "/zips/" + reply.ID); err == nil {
			io.ReadAll(dl.Body)
			dl.Body.Close()
		}
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("failed download held open while the callback was pending")
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("callback never sent")
	}
}

type failingStore struct{ store.Store }

func (failingStore) Put(string, store.Entry, time.Duration) error { return errors.New("disk full") }

func TestCreateFailsWhenStoreFails(t *testing.T) {
	hs := newServerWith(t, t.TempDir(), failingStore{})
	res, body := post(t, hs.URL, map[string]any{
		"v": 1, "key": "app1", "name": "x.zip",
		"files": []map[string]any{{"name": "c.txt", "data": []byte("inline")}},
	}, secret)
	if res.StatusCode != 500 || !strings.Contains(string(body), "server_error") {
		t.Fatalf("got %d %s", res.StatusCode, body)
	}
}

func health(t *testing.T, base string) map[string]any {
	t.Helper()
	res, err := http.Get(base + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var h map[string]any
	json.NewDecoder(res.Body).Decode(&h)
	return h
}

func TestHealthReportsStateAndActive(t *testing.T) {
	release := make(chan struct{})
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			w.Header().Set("Content-Range", "bytes 0-0/5")
			w.WriteHeader(206)
			w.Write([]byte("h"))
			return
		}
		<-release
		w.Write([]byte("hello"))
	}))
	t.Cleanup(src.Close)
	hs, s := newServerAndStruct(t, t.TempDir(), store.NewMemory(time.Now))
	started := time.Date(2026, 12, 11, 9, 30, 0, 123, time.UTC)
	s.Started = started
	s.ConfigHash = "abc123"

	h := health(t, hs.URL)
	if h["config_hash"] != "abc123" || h["started_at"] != started.Format(time.RFC3339Nano) || h["active"] != float64(0) || h["build"] != "test" || h["pid"] != float64(os.Getpid()) {
		t.Fatalf("idle health %v", h)
	}

	_, body := post(t, hs.URL, map[string]any{
		"v": 1, "key": "app1", "name": "x.zip",
		"files": []map[string]any{{"name": "a", "url": src.URL + "/a"}},
	}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	done := make(chan struct{})
	go func() {
		res, err := http.Get(hs.URL + "/zips/" + reply.ID)
		if err == nil {
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for health(t, hs.URL)["active"] != float64(1) {
		if time.Now().After(deadline) {
			t.Fatalf("active never 1: %v", health(t, hs.URL))
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	<-done
	deadline = time.Now().Add(5 * time.Second)
	for health(t, hs.URL)["active"] != float64(0) {
		if time.Now().After(deadline) {
			t.Fatalf("active never back to 0: %v", health(t, hs.URL))
		}
		time.Sleep(10 * time.Millisecond)
	}
}
