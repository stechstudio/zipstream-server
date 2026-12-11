package zip

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
)

// src pairs an entry with the key its body is fetched by.
type src struct {
	key string
	e   Entry
}

func split(ss []src) ([]Entry, []string) {
	es, ks := make([]Entry, len(ss)), make([]string, len(ss))
	for i, s := range ss {
		es[i], ks[i] = s.e, s.key
	}
	return es, ks
}

// byKey adapts a key-based fetch to an index-based Opener.
func byKey(keys []string, f func(ctx context.Context, key string) (io.ReadCloser, error)) Opener {
	return func(ctx context.Context, i int) (io.ReadCloser, error) { return f(ctx, keys[i]) }
}

// memFetch serves bodies from a map keyed by key.
func memFetch(m map[string][]byte) func(context.Context, string) (io.ReadCloser, error) {
	return func(ctx context.Context, key string) (io.ReadCloser, error) {
		b, ok := m[key]
		if !ok {
			return nil, fmt.Errorf("404 %s", key)
		}
		return io.NopCloser(bytes.NewReader(b)), nil
	}
}

func file(key, name string, size int64) src { return src{key, Entry{Name: name, Size: size}} }

func readZip(t *testing.T, b []byte) map[string][]byte {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("open zip: %v", err)
	}
	out := map[string][]byte{}
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatalf("open %s: %v", f.Name, err)
		}
		data, err := io.ReadAll(rc) // verifies CRC
		if err != nil {
			t.Fatalf("read %s: %v", f.Name, err)
		}
		out[f.Name] = data
	}
	return out
}

func TestStreamMatchesPredictedSizeAndUnzips(t *testing.T) {
	bodies := map[string][]byte{"u1": []byte("hello"), "u2": bytes.Repeat([]byte("x"), 100000), "u3": {}}
	es, ks := split([]src{file("u1", "a.txt", 5), file("u2", "dir/b.bin", 100000), file("u3", "empty", 0)})
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "", byKey(ks, memFetch(bodies)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if got, want := int64(buf.Len()), PredictSize(es, ""); got != want {
		t.Fatalf("size %d, predicted %d", got, want)
	}
	got := readZip(t, buf.Bytes())
	if string(got["a.txt"]) != "hello" || len(got["dir/b.bin"]) != 100000 || len(got["empty"]) != 0 {
		t.Fatalf("bad contents: %v", keys(got))
	}
}

func TestNamesUsedAsGiven(t *testing.T) {
	bodies := map[string][]byte{"u": []byte("1")}
	es, ks := split([]src{file("u", "x.txt", 1), file("u", "X.txt", 1)})
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "", byKey(ks, memFetch(bodies)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(zr.File) != 2 || zr.File[0].Name != "x.txt" || zr.File[1].Name != "X.txt" {
		t.Fatalf("names changed")
	}
}

func commentsAndDirs() ([]Entry, []string, map[string][]byte) {
	es, ks := split([]src{
		{"a", Entry{Name: "a.txt", Size: 5, Comment: "first"}},
		file("b", "sub/b.txt", 5),
		{"", Entry{Name: "empty/", Dir: true}},
	})
	return es, ks, map[string][]byte{"a": []byte("hello"), "b": []byte("world")}
}

func TestCommentsAndDirectories(t *testing.T) {
	es, ks, bodies := commentsAndDirs()
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "zc", byKey(ks, memFetch(bodies)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range zr.File {
		names = append(names, f.Name)
	}
	if strings.Join(names, "|") != "a.txt|sub/b.txt|empty/" {
		t.Fatalf("names %v", names)
	}
	if zr.File[0].Comment != "first" || zr.Comment != "zc" {
		t.Fatalf("comments %q %q", zr.File[0].Comment, zr.Comment)
	}
	if !zr.File[2].FileInfo().IsDir() {
		t.Fatal("empty/ is not a directory")
	}
	got := readZip(t, buf.Bytes())
	if string(got["a.txt"]) != "hello" || string(got["sub/b.txt"]) != "world" {
		t.Fatal("bad contents")
	}
}

func TestPredictSizeWithComments(t *testing.T) {
	es, ks, bodies := commentsAndDirs()
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "zc", byKey(ks, memFetch(bodies)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if int64(buf.Len()) != PredictSize(es, "zc") {
		t.Fatalf("size %d, predicted %d", buf.Len(), PredictSize(es, "zc"))
	}
	many := make([]Entry, 70000)
	mk := make([]string, len(many))
	for i := range many {
		many[i] = Entry{Name: fmt.Sprintf("f%05d", i), Comment: "c"}
		mk[i] = "e"
	}
	buf.Reset()
	if err := Stream(context.Background(), &buf, many, "zip comment", byKey(mk, memFetch(map[string][]byte{"e": {}})), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if int64(buf.Len()) != PredictSize(many, "zip comment") {
		t.Fatalf("zip64: size %d, predicted %d", buf.Len(), PredictSize(many, "zip comment"))
	}
	zr, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil || zr.Comment != "zip comment" || len(zr.File) != 70000 {
		t.Fatalf("zip64 open: %v", err)
	}
}

func TestOpenerNotCalledForDirs(t *testing.T) {
	es, _, _ := commentsAndDirs()
	var mu sync.Mutex
	var asked []int
	open := func(ctx context.Context, i int) (io.ReadCloser, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, i)
		return io.NopCloser(strings.NewReader("hello")), nil
	}
	if err := Stream(context.Background(), io.Discard, es, "", open, Prefetch{Depth: 4, Budget: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	for _, i := range asked {
		if i == 2 {
			t.Fatal("opener called for a directory")
		}
	}
}

func TestSourceErrorAborts(t *testing.T) {
	bodies := map[string][]byte{"u1": []byte("hello")}
	es, ks := split([]src{file("u1", "a", 5), file("missing", "b", 5)})
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "", byKey(ks, memFetch(bodies)), Prefetch{}); err == nil {
		t.Fatal("expected error")
	}
	if int64(buf.Len()) >= PredictSize(es, "") {
		t.Fatal("aborted stream should be shorter than predicted")
	}
}

func TestSourceSizeMismatchAborts(t *testing.T) {
	es, ks := split([]src{file("u1", "a", 5)})
	if err := Stream(context.Background(), io.Discard, es, "", byKey(ks, memFetch(map[string][]byte{"u1": []byte("hel")})), Prefetch{}); err == nil {
		t.Fatal("expected size mismatch error")
	}
}

// sparseWriter records only non-zero writes so a 5 GB zip of zeros fits in memory.
type sparseWriter struct {
	off    int64
	chunks map[int64][]byte
}

func (s *sparseWriter) Write(p []byte) (int, error) {
	for _, c := range p {
		if c != 0 {
			s.chunks[s.off] = append([]byte(nil), p...)
			break
		}
	}
	s.off += int64(len(p))
	return len(p), nil
}

func (s *sparseWriter) ReadAt(p []byte, off int64) (int, error) {
	if off >= s.off {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > s.off-off {
		n = int(s.off - off)
	}
	clear(p[:n])
	for o, c := range s.chunks {
		lo, hi := max(o, off), min(o+int64(len(c)), off+int64(n))
		if lo < hi {
			copy(p[lo-off:hi-off], c[lo-o:hi-o])
		}
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

type zeroReader struct{ n int64 }

func (z *zeroReader) Read(p []byte) (int, error) {
	if z.n == 0 {
		return 0, io.EOF
	}
	k := min(int64(len(p)), z.n)
	clear(p[:k])
	z.n -= k
	return int(k), nil
}

func TestZip64LargeFile(t *testing.T) {
	if testing.Short() {
		t.Skip("large")
	}
	const big = 5 << 30
	fetch := func(ctx context.Context, key string) (io.ReadCloser, error) {
		if key == "big" {
			return io.NopCloser(&zeroReader{n: big}), nil
		}
		return io.NopCloser(strings.NewReader("tail")), nil
	}
	es, ks := split([]src{file("big", "big.bin", big), file("t", "after.txt", 4)})
	sw := &sparseWriter{chunks: map[int64][]byte{}}
	if err := Stream(context.Background(), sw, es, "", byKey(ks, fetch), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if sw.off != PredictSize(es, "") {
		t.Fatalf("size %d, predicted %d", sw.off, PredictSize(es, ""))
	}
	zr, err := zip.NewReader(sw, sw.off)
	if err != nil {
		t.Fatalf("open zip64: %v", err)
	}
	if len(zr.File) != 2 || zr.File[0].UncompressedSize64 != big || zr.File[1].Name != "after.txt" {
		t.Fatalf("bad entries")
	}
	rc, _ := zr.File[1].Open()
	b, err := io.ReadAll(rc)
	if err != nil || string(b) != "tail" {
		t.Fatalf("entry after 4GB unreadable: %v %q", err, b)
	}
}

func TestCanceledContextStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	open := func(ctx context.Context, i int) (io.ReadCloser, error) { return nil, ctx.Err() }
	err := Stream(ctx, io.Discard, []Entry{{Name: "a", Size: 1}}, "", open, Prefetch{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func keys(m map[string][]byte) []string {
	var k []string
	for s := range m {
		k = append(k, s)
	}
	sort.Strings(k)
	return k
}
