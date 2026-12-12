package target

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

func parts(t *testing.T, dir string) []string {
	t.Helper()
	m, _ := filepath.Glob(filepath.Join(dir, "*.part-*"))
	return m
}

func TestCheckPathForWriting(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	os.Symlink(outside, filepath.Join(root, "link"))
	os.Mkdir(filepath.Join(root, "dir"), 0o755)

	if e := CheckPath(filepath.Join(root, "a/b/c.zip"), []string{root}); e != nil {
		t.Errorf("missing parents inside root: %v", e)
	}
	for _, p := range []string{
		root + "/../x.zip",
		filepath.Join(root, "link/x.zip"),
		filepath.Join(root, "dir"),
		filepath.Join(outside, "x.zip"),
	} {
		if e := CheckPath(p, []string{root}); e == nil || e.Code != protocol.CodeBadPath {
			t.Errorf("%s: got %v, want bad_path", p, e)
		}
	}
}

func mustLocal(t *testing.T, path, id string, size int64) Writer {
	t.Helper()
	w, err := Open(context.Background(), protocol.Target{Path: path}, id, size, nil)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestLocalWritesPartThenRenames(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a/b/out.zip")
	w := mustLocal(t, path, "id1", 5)
	w.Write([]byte("hello"))
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("path exists before commit")
	}
	if _, err := os.Stat(path + ".part-id1"); err != nil {
		t.Fatalf("part file: %v", err)
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(path); string(b) != "hello" {
		t.Errorf("got %q", b)
	}
	if p := parts(t, filepath.Dir(path)); len(p) > 0 {
		t.Errorf("left %v", p)
	}
}

func TestLocalAbortRemovesPart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.zip")
	os.WriteFile(path, []byte("old"), 0o644)
	w := mustLocal(t, path, "id1", 5)
	w.Write([]byte("hel"))
	w.Abort()
	if b, _ := os.ReadFile(path); string(b) != "old" {
		t.Errorf("existing file changed: %q", b)
	}
	if p := parts(t, dir); len(p) > 0 {
		t.Errorf("left %v", p)
	}
}

func TestLocalPathIsDirectoryFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.zip")
	os.Mkdir(path, 0o755)
	w, err := Open(context.Background(), protocol.Target{Path: path}, "id1", 1, nil)
	if err == nil {
		w.Write([]byte("x"))
		if err = w.Commit(); err == nil {
			t.Fatal("wrote over a directory")
		}
		w.Abort()
	}
	if p := parts(t, dir); len(p) > 0 {
		t.Errorf("left %v", p)
	}

	// A parent that is a file can't be created.
	os.WriteFile(filepath.Join(dir, "file"), nil, 0o644)
	if _, err := Open(context.Background(), protocol.Target{Path: filepath.Join(dir, "file/x.zip")}, "id1", 1, nil); err == nil {
		t.Error("opened under a file")
	}
}

func TestLocalConcurrentWritersNeverExposePartial(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.zip")
	a := mustLocal(t, path, "a", 6)
	b := mustLocal(t, path, "b", 6)
	a.Write([]byte("aaa"))
	b.Write([]byte("bbb"))
	a.Write([]byte("aaa"))
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("path exists before commit")
	}
	b.Write([]byte("bbb"))
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != "aaaaaa" && string(got) != "bbbbbb" {
		t.Errorf("got %q", got)
	}
	if p := parts(t, dir); len(p) > 0 {
		t.Errorf("left %v", p)
	}
}

type putRecord struct {
	method string
	header http.Header
	length int64
	body   []byte
	err    error
}

func putServer(t *testing.T, status int) (*httptest.Server, chan putRecord) {
	got := make(chan putRecord, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		got <- putRecord{r.Method, r.Header, r.ContentLength, body, err}
		w.WriteHeader(status)
	}))
	t.Cleanup(s.Close)
	return s, got
}

func TestPutSendsLengthAndHeaders(t *testing.T) {
	s, got := putServer(t, 200)
	tg := protocol.Target{URL: s.URL + "/k.zip?sig=1", Headers: map[string]string{"Content-Type": "application/zip", "X-Amz-Meta-A": "b"}}
	w, err := Open(context.Background(), tg, "id1", 10, http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	w.Write([]byte("hello"))
	w.Write([]byte("world"))
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
	r := <-got
	if r.method != "PUT" || r.length != 10 || string(r.body) != "helloworld" {
		t.Errorf("got %s %d %q", r.method, r.length, r.body)
	}
	if r.header.Get("Content-Type") != "application/zip" || r.header.Get("X-Amz-Meta-A") != "b" {
		t.Errorf("headers %v", r.header)
	}
}

func TestPutFailureStatus(t *testing.T) {
	s, _ := putServer(t, 403)
	w, _ := Open(context.Background(), protocol.Target{URL: s.URL}, "id1", 3, http.DefaultClient)
	w.Write([]byte("abc"))
	err := w.Commit()
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Errorf("got %v", err)
	}
}

func TestPutAbortSendsNothingComplete(t *testing.T) {
	s, got := putServer(t, 200)
	w, _ := Open(context.Background(), protocol.Target{URL: s.URL}, "id1", 10, http.DefaultClient)
	w.Write([]byte("hello"))
	w.Abort()
	r := <-got
	if r.err == nil || bytes.Equal(r.body, []byte("helloworld")) {
		t.Errorf("server read %q, err %v", r.body, r.err)
	}
}

func TestPutErrorHidesQuery(t *testing.T) {
	w, err := Open(context.Background(), protocol.Target{URL: "http://127.0.0.1:1/k?X-Amz-Signature=secret"}, "id1", 3, http.DefaultClient)
	if err == nil {
		w.Write([]byte("abc"))
		err = w.Commit()
	}
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("got %v", err)
	}
}

type refuseDial struct{}

// Like a transport whose dial fails: it closes the request body and returns the error.
func (refuseDial) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Body.Close()
	return nil, errors.New("blocked address: 10.0.0.5")
}

// A dial failure closes the pipe under the zip writer; its Write must report
// why the upload failed, not "read/write on closed pipe".
func TestPutWriteReportsWhyTheUploadFailed(t *testing.T) {
	w, err := Open(context.Background(), protocol.Target{URL: "http://10.0.0.5/k"}, "id1", 1<<20, &http.Client{Transport: refuseDial{}})
	if err != nil {
		t.Fatal(err)
	}
	var werr error
	for i := 0; i < 100 && werr == nil; i++ {
		_, werr = w.Write(make([]byte, 64<<10))
	}
	if werr == nil || !strings.Contains(werr.Error(), "blocked address") {
		t.Fatalf("Write error = %v, want the upload's error", werr)
	}
	w.Abort()
}
