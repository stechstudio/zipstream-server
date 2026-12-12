package server

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
	"github.com/stechstudio/zipstream-server/internal/store"
)

func createZip(t *testing.T, base string, list map[string]any) protocol.Reply {
	t.Helper()
	res, body := post(t, base, list, secret)
	if res.StatusCode != 201 {
		t.Fatalf("create: %d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	return reply
}

func noParts(t *testing.T, dir string) {
	t.Helper()
	if m, _ := filepath.Glob(filepath.Join(dir, "*.part-*")); len(m) > 0 {
		t.Errorf("left %v", m)
	}
}

func TestCacheLocalWithDownload(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello world"), 0o644)
	cachePath := filepath.Join(root, "cache/out.zip")
	rec, cbURL := newRecorder(t)
	hs := newServer(t, root)
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "a.txt", "path": filepath.Join(root, "a.txt")}},
		"cache": map[string]any{"path": cachePath}})

	res, err := http.Get(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(res.Body)
	res.Body.Close()
	cb := rec.wait(t)
	cached, _ := os.ReadFile(cachePath)
	if int64(len(got)) != reply.Size || !bytes.Equal(got, cached) {
		t.Fatalf("download %d bytes, cache %d bytes, want %d and equal", len(got), len(cached), reply.Size)
	}
	if cb.Status != protocol.StatusCompleted || cb.Cache == nil || cb.Cache.Status != protocol.StatusCompleted || cb.Cache.Error != nil {
		t.Fatalf("callback %+v cache %+v", cb, cb.Cache)
	}
	noParts(t, filepath.Dir(cachePath))
}

func TestCacheCompletesWhenVisitorLeaves(t *testing.T) {
	const size = 4 << 20
	release := make(chan struct{})
	sent := make(chan struct{})
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(size))
		w.Write(make([]byte, 64<<10))
		w.(http.Flusher).Flush()
		close(sent)
		<-release
		w.Write(make([]byte, size-64<<10))
	}))
	defer src.Close()
	root := t.TempDir()
	cachePath := filepath.Join(root, "out.zip")
	rec, cbURL := newRecorder(t)
	hs, s := newServerAndStruct(t, root, store.NewMemory(time.Now))
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "big", "url": src.URL, "size": size}},
		"cache": map[string]any{"path": cachePath}})

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", hs.URL+"/zips/"+reply.ID, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.ReadFull(res.Body, make([]byte, 1024))
	<-sent
	cancel()
	res.Body.Close()

	time.Sleep(200 * time.Millisecond)
	if s.Active() != 1 {
		t.Fatalf("active %d after the visitor left; the cache is still being written", s.Active())
	}
	close(release)

	cb := rec.wait(t)
	if cb.Status != protocol.StatusCancelled || cb.Cache == nil || cb.Cache.Status != protocol.StatusCompleted {
		t.Fatalf("callback %+v cache %+v", cb, cb.Cache)
	}
	zr, err := zip.OpenReader(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	if len(zr.File) != 1 || zr.File[0].UncompressedSize64 != size {
		t.Fatalf("cache holds %+v", zr.File)
	}
	rc, _ := zr.File[0].Open()
	if n, err := io.Copy(io.Discard, rc); err != nil || n != size {
		t.Fatalf("read %d: %v", n, err)
	}
	for i := 0; i < 50 && s.Active() != 0; i++ {
		time.Sleep(20 * time.Millisecond)
	}
	if s.Active() != 0 {
		t.Fatalf("active %d after the cache finished", s.Active())
	}
}

func TestCacheFailureKeepsDownload(t *testing.T) {
	src := sources(t)
	refuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer refuse.Close()
	rec, cbURL := newRecorder(t)
	hs := newServer(t, t.TempDir())
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "a", "url": src.URL + "/a", "size": 11}},
		"cache": map[string]any{"url": refuse.URL + "/k.zip?sig=secret"}})
	res, err := http.Get(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if int64(len(got)) != reply.Size {
		t.Fatalf("download %d of %d bytes", len(got), reply.Size)
	}
	cb := rec.wait(t)
	if cb.Status != protocol.StatusCompleted || cb.Cache == nil || cb.Cache.Status != protocol.StatusFailed || cb.Cache.Error == nil {
		t.Fatalf("callback %+v cache %+v", cb, cb.Cache)
	}
	if strings.Contains(*cb.Cache.Error, "secret") {
		t.Errorf("error shows the signature: %s", *cb.Cache.Error)
	}
}

func TestCacheOverMaxSizeSkipped(t *testing.T) {
	src := sources(t)
	root := t.TempDir()
	cachePath := filepath.Join(root, "out.zip")
	rec, cbURL := newRecorder(t)
	hs := newServer(t, root)
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "a", "url": src.URL + "/a", "size": 11}},
		"cache": map[string]any{"path": cachePath, "max_size": 1}})
	res, _ := http.Get(hs.URL + "/zips/" + reply.ID)
	got, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if int64(len(got)) != reply.Size {
		t.Fatalf("download %d of %d bytes", len(got), reply.Size)
	}
	cb := rec.wait(t)
	want := "zip is " + strconv.FormatInt(reply.Size, 10) + " bytes; the target allows 1"
	if cb.Status != protocol.StatusCompleted || cb.Cache == nil || cb.Cache.Status != protocol.StatusFailed || cb.Cache.Error == nil || *cb.Cache.Error != want {
		t.Fatalf("callback %+v cache %+v", cb, cb.Cache)
	}
	if _, err := os.Stat(cachePath); !os.IsNotExist(err) {
		t.Error("cache written")
	}
	noParts(t, root)
}

func TestSourceFailureFailsCache(t *testing.T) {
	src := sources(t)
	root := t.TempDir()
	cachePath := filepath.Join(root, "out.zip")
	rec, cbURL := newRecorder(t)
	hs := newServer(t, root)
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{
			{"name": "a", "url": src.URL + "/a", "size": 11},
			{"name": "b", "url": src.URL + "/gone", "size": 5},
		},
		"cache": map[string]any{"path": cachePath}})
	res, _ := http.Get(hs.URL + "/zips/" + reply.ID)
	io.ReadAll(res.Body)
	res.Body.Close()
	cb := rec.wait(t)
	if cb.Status != protocol.StatusFailed || cb.Cache == nil || cb.Cache.Status != protocol.StatusFailed {
		t.Fatalf("callback %+v cache %+v", cb, cb.Cache)
	}
	if _, err := os.Stat(cachePath); !os.IsNotExist(err) {
		t.Error("cache written")
	}
	noParts(t, root)
}

func TestTargetPathOutsideRoots(t *testing.T) {
	hs := newServer(t, t.TempDir())
	outside := filepath.Join(t.TempDir(), "out.zip")
	for _, field := range []string{"cache", "save"} {
		res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1",
			"files": []map[string]any{{"name": "a", "data": "YQ=="}},
			field:   map[string]any{"path": outside}}, secret)
		if res.StatusCode != 422 || !strings.Contains(string(body), protocol.CodeBadPath) {
			t.Errorf("%s: %d %s", field, res.StatusCode, body)
		}
	}
}

func TestNoCacheFieldWithoutCache(t *testing.T) {
	raw := make(chan string, 1)
	cbs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		raw <- string(b)
	}))
	defer cbs.Close()
	hs := newServer(t, t.TempDir())
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbs.URL,
		"files": []map[string]any{{"name": "a", "data": "YQ=="}}})
	res, _ := http.Get(hs.URL + "/zips/" + reply.ID)
	io.ReadAll(res.Body)
	res.Body.Close()
	select {
	case b := <-raw:
		if strings.Contains(b, `"cache"`) {
			t.Errorf("callback %s", b)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no callback")
	}
}

type putRecord struct {
	header http.Header
	body   []byte
}

func putRecorder(t *testing.T, status int) (*httptest.Server, chan putRecord) {
	got := make(chan putRecord, 4)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- putRecord{r.Header, b}
		w.WriteHeader(status)
	}))
	t.Cleanup(s.Close)
	return s, got
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// A visitor can be gone before the handler starts streaming. The cache must
// still be written: the kill for the visitor must not leave the fanout empty.
func TestCacheCompletesWhenVisitorIsGoneBeforeStreaming(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.bin"), bytes.Repeat([]byte("x"), 1<<20), 0o644)
	cachePath := filepath.Join(root, "cache/out.zip")
	rec, cbURL := newRecorder(t)
	hs, s := newServerAndStruct(t, root, store.NewMemory(time.Now))
	reply := createZip(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "a.bin", "path": filepath.Join(root, "a.bin")}},
		"cache": map[string]any{"path": cachePath}})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("GET", "/zips/"+reply.ID, nil).WithContext(ctx)
	func() {
		defer func() {
			if p := recover(); p != nil && p != http.ErrAbortHandler {
				panic(p)
			}
		}()
		s.Routes().ServeHTTP(httptest.NewRecorder(), req)
	}()

	cb := rec.wait(t)
	if cb.Status != protocol.StatusCancelled || cb.Cache == nil || cb.Cache.Status != protocol.StatusCompleted {
		t.Fatalf("callback %+v cache %+v, want cancelled with a completed cache", cb, cb.Cache)
	}
	if fi, err := os.Stat(cachePath); err != nil || fi.Size() != reply.Size {
		t.Fatalf("cache file: %v %v, want %d bytes", fi, err, reply.Size)
	}
	noParts(t, filepath.Dir(cachePath))
}
