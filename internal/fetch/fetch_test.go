package fetch

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/guard"
	"github.com/stechstudio/zipstream-server/internal/protocol"
)

func newFetcher() *Fetcher {
	return &Fetcher{Client: http.DefaultClient, Backoff: func(int) time.Duration { return 0 }}
}

func size(n int64) *int64 { return &n }

func serve(t *testing.T, h http.HandlerFunc) (*httptest.Server, *atomic.Int32) {
	var hits atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		h(w, r)
	}))
	t.Cleanup(s.Close)
	return s, &hits
}

func TestSizeFromContentRange(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=0-0" {
			t.Errorf("range %q", r.Header.Get("Range"))
		}
		w.Header().Set("Content-Range", "bytes 0-0/12345")
		w.WriteHeader(206)
		w.Write([]byte("x"))
	})
	sizes, err := newFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
	if err != nil || sizes[0] != 12345 {
		t.Fatalf("got %v %v", sizes, err)
	}
}

func TestSizeFromContentLengthWhenRangeIgnored(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "77")
		w.Write(make([]byte, 77))
	})
	sizes, err := newFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
	if err != nil || sizes[0] != 77 {
		t.Fatalf("got %v %v", sizes, err)
	}
}

// R2 answers bytes=0-0 on an empty object with 416 and no Content-Range; S3 adds "bytes */0".
func TestSizeOfEmptyObjectFrom416(t *testing.T) {
	for _, cr := range []string{"", "bytes */0"} {
		s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
			if cr != "" {
				w.Header().Set("Content-Range", cr)
			}
			w.WriteHeader(416)
		})
		sizes, err := newFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
		if err != nil || sizes[0] != 0 {
			t.Fatalf("Content-Range %q: got %v %v", cr, sizes, err)
		}
	}
}

func TestSizeUnknownWithoutLength(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("chunk"))
		w.(http.Flusher).Flush()
		w.Write([]byte("chunk"))
	})
	_, err := newFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
	if err == nil || err.Code != protocol.CodeSizeUnknown || err.Status != 422 {
		t.Fatalf("got %v", err)
	}
}

func TestSizeUnknownOn403(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(403) })
	_, err := newFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
	if err == nil || err.Code != protocol.CodeSizeUnknown {
		t.Fatalf("got %v", err)
	}
}

func TestKnownSizesNotLookedUp(t *testing.T) {
	s, hits := serve(t, func(w http.ResponseWriter, r *http.Request) {})
	sizes, err := newFetcher().Sizes(context.Background(), []protocol.File{
		{Name: "a", URL: s.URL, Size: size(5)},
		{Name: "b", URL: s.URL, Size: size(0)},
	})
	if err != nil || hits.Load() != 0 || sizes[0] != 5 || sizes[1] != 0 {
		t.Fatalf("got %v %v, %d requests", sizes, err, hits.Load())
	}
}

func TestSizesOfPathAndData(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	os.WriteFile(p, []byte("12345678"), 0o644)
	sizes, err := newFetcher().Sizes(context.Background(), []protocol.File{
		{Name: "p", Path: p}, {Name: "d", Data: []byte("abc"), HasData: true},
	})
	if err != nil || sizes[0] != 8 || sizes[1] != 3 {
		t.Fatalf("got %v %v", sizes, err)
	}
}

func TestOpenRetries5xxThenSucceeds(t *testing.T) {
	var n atomic.Int32
	s, hits := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) < 3 {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte("body"))
	})
	rc, err := newFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "body" || hits.Load() != 3 {
		t.Fatalf("got %q after %d requests", b, hits.Load())
	}
}

func TestOpenRetries429(t *testing.T) {
	var n atomic.Int32
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) < 2 {
			w.WriteHeader(429)
			return
		}
		w.Write([]byte("ok"))
	})
	rc, err := newFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	rc.Close()
}

func TestOpenGivesUpAfterThree(t *testing.T) {
	s, hits := serve(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	if _, err := newFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL}); err == nil {
		t.Fatal("expected error")
	}
	if hits.Load() != 3 {
		t.Fatalf("%d requests", hits.Load())
	}
}

func TestOpenNoRetryOn404(t *testing.T) {
	s, hits := serve(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	if _, err := newFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL}); err == nil {
		t.Fatal("expected error")
	}
	if hits.Load() != 1 {
		t.Fatalf("%d requests", hits.Load())
	}
}

func TestOpenRetriesConnectionError(t *testing.T) {
	s := httptest.NewServer(http.NotFoundHandler())
	url := s.URL
	s.Close()
	start := time.Now()
	f := newFetcher()
	var calls atomic.Int32
	f.Backoff = func(int) time.Duration { calls.Add(1); return 0 }
	if _, err := f.Open(context.Background(), protocol.File{Name: "a", URL: url}); err == nil {
		t.Fatal("expected error")
	}
	if calls.Load() != 2 || time.Since(start) > 5*time.Second {
		t.Fatalf("backoff called %d times", calls.Load())
	}
}

func TestOpenPathAndData(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	os.WriteFile(p, []byte("from disk"), 0o644)
	for want, f := range map[string]protocol.File{
		"from disk": {Name: "p", Path: p},
		"inline":    {Name: "d", Data: []byte("inline"), HasData: true},
	} {
		rc, err := newFetcher().Open(context.Background(), f)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(rc)
		rc.Close()
		if string(b) != want {
			t.Fatalf("got %q", b)
		}
	}
}

func TestErrorsHideQueryString(t *testing.T) {
	s := httptest.NewServer(http.NotFoundHandler())
	url := s.URL + "/obj?X-Amz-Signature=sekrit&X-Amz-Credential=AKIA"
	s.Close()
	f := newFetcher()
	file := protocol.File{Name: "a", URL: url}
	_, perr := f.Sizes(context.Background(), []protocol.File{file})
	if perr == nil {
		t.Fatal("expected size error")
	}
	_, err := f.Open(context.Background(), file)
	if err == nil {
		t.Fatal("expected open error")
	}
	for _, msg := range []string{perr.Message, err.Error()} {
		if strings.Contains(msg, "sekrit") || strings.Contains(msg, "AKIA") {
			t.Fatalf("query string leaked: %s", msg)
		}
		if !strings.Contains(msg, "/obj") {
			t.Fatalf("path missing from error: %s", msg)
		}
	}
}

func TestBlockedSizeLookupRefused(t *testing.T) {
	src, _ := serve(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("x")) })
	f := &Fetcher{Client: &http.Client{Transport: guard.Transport(false)}, Backoff: func(int) time.Duration { return 0 }}
	_, err := f.Sizes(context.Background(), []protocol.File{{Name: "a", URL: src.URL}})
	if err == nil || err.Status != 422 || err.Code != protocol.CodeBlockedAddress || !strings.Contains(err.Message, "a: ") {
		t.Fatalf("got %+v", err)
	}
}

// hang answers nothing until the client gives up.
func hang(w http.ResponseWriter, r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-time.After(5 * time.Second):
	}
}

func idleFetcher() *Fetcher {
	f := newFetcher()
	f.Idle = 50 * time.Millisecond
	return f
}

func TestOpenGivesUpWhenNoAnswer(t *testing.T) {
	s, _ := serve(t, hang)
	start := time.Now()
	_, err := idleFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL})
	if err == nil || !strings.Contains(err.Error(), "no answer in 50ms") {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
}

func TestSizeLookupGivesUpWhenNoAnswer(t *testing.T) {
	s, _ := serve(t, hang)
	_, err := idleFetcher().Sizes(context.Background(), []protocol.File{{Name: "a", URL: s.URL}})
	if err == nil || !strings.Contains(err.Message, "a: size lookup failed") || !strings.Contains(err.Message, "no answer in 50ms") {
		t.Fatalf("got %v", err)
	}
}

func TestOpenFailsBodyThatStopsSending(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.Write(make([]byte, 10))
		w.(http.Flusher).Flush()
		hang(w, r)
	})
	body, err := idleFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	start := time.Now()
	_, err = io.ReadAll(body)
	if err == nil || !strings.Contains(err.Error(), "no data for 50ms") {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
}

func TestOpenBodyWaitsWhileNotRead(t *testing.T) {
	s, _ := serve(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("hello")) })
	body, err := idleFetcher().Open(context.Background(), protocol.File{Name: "a", URL: s.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	time.Sleep(150 * time.Millisecond) // the zip writer is busy elsewhere
	got, err := io.ReadAll(body)
	if err != nil || string(got) != "hello" {
		t.Fatalf("got %q %v", got, err)
	}
}
