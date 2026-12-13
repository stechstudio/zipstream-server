// Package fetch opens file sources (url, path, data) and looks up their sizes.
package fetch

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stechstudio/zipstream-server/internal/guard"
	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// Fetcher opens sources. Attempts applies to url sources only.
type Fetcher struct {
	Client   *http.Client
	Attempts int                             // default 3
	Backoff  func(attempt int) time.Duration // default 200ms, 400ms, ...
	Idle     time.Duration                   // default 30s; see get
}

const lookupConcurrency = 16

func (f *Fetcher) attempts() int {
	if f.Attempts > 0 {
		return f.Attempts
	}
	return 3
}

func (f *Fetcher) backoff(attempt int) time.Duration {
	if f.Backoff != nil {
		return f.Backoff(attempt)
	}
	return time.Duration(200<<attempt) * time.Millisecond
}

func (f *Fetcher) idle() time.Duration {
	if f.Idle > 0 {
		return f.Idle
	}
	return 30 * time.Second
}

// get sends a GET. It gives up if the source sends no headers within Idle,
// and a Read of the body it returns fails if no data comes within Idle. The
// clock runs only while waiting on the source, not while the caller holds
// the body unread.
func (f *Fetcher) get(ctx context.Context, src string, rangeHeader string) (*http.Response, error) {
	idle := f.idle()
	ctx, cancel := context.WithCancel(ctx)
	late := new(atomic.Bool)
	timer := time.AfterFunc(idle, func() { late.Store(true); cancel() })
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
	if err != nil {
		timer.Stop()
		cancel()
		return nil, errors.New("bad source url")
	}
	// Ask for raw bytes; this also stops net/http from decompressing.
	req.Header.Set("Accept-Encoding", "identity")
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	res, err := f.Client.Do(req)
	timer.Stop()
	if err != nil {
		cancel()
		if late.Load() {
			return nil, fmt.Errorf("no answer in %s", idle)
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			// A presigned URL's query holds its signature: keep it out of logs and callbacks.
			ue.URL = withoutQuery(ue.URL)
		}
		return nil, err
	}
	res.Body = &idleBody{ReadCloser: res.Body, timer: timer, idle: idle, late: late, cancel: cancel}
	return res, nil
}

// idleBody fails a Read that waits longer than idle for data.
type idleBody struct {
	io.ReadCloser
	timer  *time.Timer
	idle   time.Duration
	late   *atomic.Bool
	cancel context.CancelFunc
}

func (b *idleBody) Read(p []byte) (int, error) {
	b.timer.Reset(b.idle)
	n, err := b.ReadCloser.Read(p)
	b.timer.Stop()
	if err != nil && b.late.Load() {
		err = fmt.Errorf("no data for %s", b.idle)
	}
	return n, err
}

func (b *idleBody) Close() error {
	b.timer.Stop()
	b.cancel()
	return b.ReadCloser.Close()
}

func withoutQuery(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(source url)"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}

// Sizes returns every file's size, looking up the ones the list left out.
func (f *Fetcher) Sizes(ctx context.Context, files []protocol.File) ([]int64, *protocol.Error) {
	sizes := make([]int64, len(files))
	errs := make([]*protocol.Error, len(files))
	sem := make(chan struct{}, lookupConcurrency)
	var wg sync.WaitGroup
	for i, file := range files {
		switch {
		case file.Size != nil:
			sizes[i] = *file.Size
		case file.HasData:
			sizes[i] = int64(len(file.Data))
		case file.Path != "":
			st, err := os.Stat(file.Path)
			if err != nil || !st.Mode().IsRegular() {
				return nil, unknown(file, "cannot stat %s", file.Path)
			}
			sizes[i] = st.Size()
		default:
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				sizes[i], errs[i] = f.urlSize(ctx, file)
			}()
		}
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return sizes, nil
}

func (f *Fetcher) urlSize(ctx context.Context, file protocol.File) (int64, *protocol.Error) {
	res, err := f.get(ctx, file.URL, "bytes=0-0")
	if errors.Is(err, guard.ErrBlocked) {
		return 0, &protocol.Error{Status: 422, Code: protocol.CodeBlockedAddress, Message: file.Name + ": " + err.Error()}
	}
	if err != nil {
		return 0, unknown(file, "size lookup failed: %v", err)
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusPartialContent:
		cr := res.Header.Get("Content-Range")
		if i := strings.LastIndexByte(cr, '/'); i >= 0 {
			if n, err := strconv.ParseInt(cr[i+1:], 10, 64); err == nil {
				return n, nil
			}
		}
		return 0, unknown(file, "unreadable Content-Range %q", cr)
	case http.StatusRequestedRangeNotSatisfiable:
		// Only an empty object can't satisfy bytes=0-0. R2 sends no Content-Range; S3 sends "bytes */0".
		return 0, nil
	case http.StatusOK:
		if res.ContentLength >= 0 {
			return res.ContentLength, nil
		}
		return 0, unknown(file, "source sent no length")
	default:
		return 0, unknown(file, "size lookup returned %d", res.StatusCode)
	}
}

func unknown(file protocol.File, format string, args ...any) *protocol.Error {
	return &protocol.Error{Status: 422, Code: protocol.CodeSizeUnknown, Message: file.Name + ": " + fmt.Sprintf(format, args...)}
}

// Open returns the file's body. A url source is retried on a connection
// error, a 5xx or a 429; no bytes have been handed out when it retries.
func (f *Fetcher) Open(ctx context.Context, file protocol.File) (io.ReadCloser, error) {
	switch {
	case file.HasData:
		return io.NopCloser(bytes.NewReader(file.Data)), nil
	case file.Path != "":
		return os.Open(file.Path)
	}
	var last error
	for attempt := 0; attempt < f.attempts(); attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(f.backoff(attempt - 1)):
			}
		}
		res, err := f.get(ctx, file.URL, "")
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			last = err
			continue
		}
		if res.StatusCode == http.StatusOK {
			return res.Body, nil
		}
		res.Body.Close()
		last = fmt.Errorf("source returned %d", res.StatusCode)
		if res.StatusCode < 500 && res.StatusCode != http.StatusTooManyRequests {
			return nil, last
		}
	}
	return nil, errors.Join(fmt.Errorf("gave up after %d attempts", f.attempts()), last)
}
