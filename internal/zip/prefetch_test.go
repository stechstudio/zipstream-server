package zip

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type trackedBody struct {
	io.Reader
	onClose func()
	once    sync.Once
}

func (b *trackedBody) Close() error { b.once.Do(b.onClose); return nil }

// slowFetch simulates S3 round-trip latency and tracks open bodies.
type slowFetch struct {
	latency time.Duration
	sizes   map[string]int64
	open    atomic.Int32
	maxOpen atomic.Int32
	// maxOpenDuringBig is the most bodies open while "big" was open.
	bigOpen          atomic.Bool
	maxOpenDuringBig atomic.Int32
}

func (f *slowFetch) fetch(ctx context.Context, url string) (io.ReadCloser, error) {
	time.Sleep(f.latency)
	n := f.open.Add(1)
	if url == "big" {
		f.bigOpen.Store(true)
	}
	for {
		m := f.maxOpen.Load()
		if n <= m || f.maxOpen.CompareAndSwap(m, n) {
			break
		}
	}
	if f.bigOpen.Load() && n > f.maxOpenDuringBig.Load() {
		f.maxOpenDuringBig.Store(n)
	}
	return &trackedBody{Reader: io.LimitReader(zeroSrc{}, f.sizes[url]), onClose: func() {
		if url == "big" {
			f.bigOpen.Store(false)
		}
		f.open.Add(-1)
	}}, nil
}

type zeroSrc struct{}

func (zeroSrc) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func smallFiles(n int) ([]Entry, []string, map[string]int64) {
	files := make([]Entry, n)
	ks := make([]string, n)
	sizes := map[string]int64{}
	for i := range files {
		u := fmt.Sprintf("u%d", i)
		files[i] = Entry{Name: u + ".bin", Size: 1000}
		ks[i] = u
		sizes[u] = 1000
	}
	return files, ks, sizes
}

func TestPrefetchOverlapsSmallFileLatency(t *testing.T) {
	files, ks, sizes := smallFiles(20)
	f := &slowFetch{latency: 50 * time.Millisecond, sizes: sizes}
	var buf bytes.Buffer
	start := time.Now()
	if err := Stream(context.Background(), &buf, files, "", byKey(ks, f.fetch), Prefetch{Depth: 8, Budget: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el > 400*time.Millisecond { // sequential would be ~1s
		t.Fatalf("took %s, prefetch not overlapping", el)
	}
	if int64(buf.Len()) != PredictSize(files, "") || len(readZip(t, buf.Bytes())) != 20 {
		t.Fatal("bad zip")
	}
	if f.maxOpen.Load() > 9 {
		t.Fatalf("opened %d at once, depth is 8", f.maxOpen.Load())
	}
}

func TestPrefetchOpensNextOnlyNearEndOfLargeFile(t *testing.T) {
	const big = 5 << 20
	var bigRead atomic.Int64
	var s2OpenedAt atomic.Int64
	s2OpenedAt.Store(-1)
	fetch := func(ctx context.Context, url string) (io.ReadCloser, error) {
		switch url {
		case "big":
			return io.NopCloser(&countingReader{r: io.LimitReader(zeroSrc{}, big), n: &bigRead}), nil
		case "s2":
			s2OpenedAt.Store(bigRead.Load())
		}
		return io.NopCloser(io.LimitReader(zeroSrc{}, 10)), nil
	}
	files, ks := split([]src{file("s1", "a", 10), file("big", "b", big), file("s2", "c", 10)})
	if err := Stream(context.Background(), io.Discard, files, "", byKey(ks, fetch), Prefetch{Depth: 8, Budget: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if at := s2OpenedAt.Load(); at < big-(1<<20)-(256<<10) {
		t.Fatalf("next file opened after only %d of %d bytes of the large file", at, big)
	}
}

type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func TestPrefetchClosesUnusedBodiesOnError(t *testing.T) {
	files, ks, sizes := smallFiles(10)
	sizes["u0"] = 5 // size mismatch aborts on the first file
	f := &slowFetch{latency: 5 * time.Millisecond, sizes: sizes}
	if err := Stream(context.Background(), io.Discard, files, "", byKey(ks, f.fetch), Prefetch{Depth: 8, Budget: 1 << 20}); err == nil {
		t.Fatal("expected error")
	}
	deadline := time.Now().Add(time.Second)
	for f.open.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := f.open.Load(); n != 0 {
		t.Fatalf("%d prefetched bodies leaked", n)
	}
}
