// Package target writes a finished zip somewhere other than a visitor: a local
// file, or an HTTP PUT to a presigned URL. Either way the zip appears only once
// it is complete.
package target

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// Writer takes a zip's bytes. Commit makes the zip appear; Abort discards it.
// Abort is safe to call after Commit or after a failed Write.
type Writer interface {
	io.Writer
	Commit() error
	Abort()
}

// CheckPath refuses p unless, with links resolved, it would be written inside
// one of roots. An existing p must be a regular file. Missing folders are fine:
// the writer creates them.
func CheckPath(p string, roots []string) *protocol.Error {
	refuse := &protocol.Error{Status: 422, Code: protocol.CodeBadPath, Message: p + " is not a writable path inside an allowed root"}
	if !filepath.IsAbs(p) {
		return refuse
	}
	// Resolve the deepest folder that exists, then add back the rest. Clean
	// removed any "..", so the rest can't climb out.
	dir, rest := filepath.Clean(p), ""
	var real string
	for {
		if r, err := filepath.EvalSymlinks(dir); err == nil {
			real = filepath.Join(r, rest)
			break
		}
		if parent := filepath.Dir(dir); parent != dir {
			rest = filepath.Join(filepath.Base(dir), rest)
			dir = parent
			continue
		}
		return refuse
	}
	if st, err := os.Stat(real); err == nil && !st.Mode().IsRegular() {
		return refuse
	}
	for _, root := range roots {
		r, err := filepath.EvalSymlinks(root)
		if err != nil {
			continue
		}
		if rel, err := filepath.Rel(filepath.Clean(r), real); err == nil && filepath.IsLocal(rel) {
			return nil
		}
	}
	return refuse
}

// Open starts writing a zip of size bytes to t. id names the local part file,
// so zips written to the same path at once don't share one. client sends PUTs.
func Open(ctx context.Context, t protocol.Target, id string, size int64, client *http.Client) (Writer, error) {
	if t.Path != "" {
		return openLocal(t.Path, id)
	}
	return openPut(ctx, t, size, client)
}

type local struct {
	f          *os.File
	part, path string
	done       bool
}

func openLocal(path, id string) (*local, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o777); err != nil {
		return nil, err
	}
	part := path + ".part-" + id
	f, err := os.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return nil, err
	}
	return &local{f: f, part: part, path: path}, nil
}

func (l *local) Write(p []byte) (int, error) { return l.f.Write(p) }

func (l *local) Commit() error {
	if l.done {
		return errors.New("already finished")
	}
	l.done = true
	err := l.f.Close()
	if err == nil {
		err = os.Rename(l.part, l.path)
	}
	if err != nil {
		os.Remove(l.part)
	}
	return err
}

func (l *local) Abort() {
	if l.done {
		return
	}
	l.done = true
	l.f.Close()
	os.Remove(l.part)
}

var errAborted = errors.New("upload aborted")

type put struct {
	pw   *io.PipeWriter
	done chan struct{}
	err  error // set before done closes
	once sync.Once
}

func openPut(ctx context.Context, t protocol.Target, size int64, client *http.Client) (*put, error) {
	pr, pw := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, t.URL, pr)
	if err != nil {
		return nil, errors.New("bad target url")
	}
	req.ContentLength = size
	for k, v := range t.Headers {
		req.Header.Set(k, v)
	}
	p := &put{pw: pw, done: make(chan struct{})}
	go func() {
		p.err = send(client, req)
		// Unblock and fail any Write still waiting for the upload to read it.
		if p.err != nil {
			pr.CloseWithError(p.err)
		} else {
			pr.CloseWithError(errors.New("upload already finished"))
		}
		close(p.done)
	}()
	return p, nil
}

var s3Code = regexp.MustCompile(`<Code>([A-Za-z]+)</Code>`)

func send(client *http.Client, req *http.Request) error {
	where := withoutQuery(req.URL.String())
	res, err := client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			// A presigned URL's query holds its signature: keep it out of logs and callbacks.
			ue.URL = where
			return ue
		}
		return fmt.Errorf("upload to %s: %w", where, err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if res.StatusCode/100 != 2 {
		// S3 explains itself in an XML <Code>. The rest of its reply can echo
		// the signed request, so only the code is kept.
		if m := s3Code.FindSubmatch(body); m != nil {
			return fmt.Errorf("upload to %s returned %s (%s)", where, res.Status, m[1])
		}
		return fmt.Errorf("upload to %s returned %s", where, res.Status)
	}
	return nil
}

func (p *put) Write(b []byte) (int, error) {
	n, err := p.pw.Write(b)
	if err != nil {
		// The pipe closes when the upload ends, as when a dial fails and the
		// transport closes the body. The upload's own error says why.
		<-p.done
		if p.err != nil {
			return n, p.err
		}
	}
	return n, err
}

func (p *put) Commit() error {
	p.once.Do(func() { p.pw.Close() })
	<-p.done
	return p.err
}

func (p *put) Abort() {
	p.once.Do(func() { p.pw.CloseWithError(errAborted) })
	<-p.done
}

func withoutQuery(s string) string {
	u, err := url.Parse(s)
	if err != nil {
		return "(target url)"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}
