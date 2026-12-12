// Package server serves the hand-off routes: create a download, stream it,
// and report health.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/stechstudio/zipstream-server/internal/callback"
	"github.com/stechstudio/zipstream-server/internal/fetch"
	"github.com/stechstudio/zipstream-server/internal/protocol"
	"github.com/stechstudio/zipstream-server/internal/store"
	"github.com/stechstudio/zipstream-server/internal/target"
	"github.com/stechstudio/zipstream-server/internal/zip"
)

const maxBody = 64 << 20

// App is one Laravel app allowed to hand off zips.
type App struct {
	Key          string
	Secret       []byte
	AllowedRoots []string
}

type Server struct {
	Apps     map[string]App
	Store    store.Store
	Fetch    *fetch.Fetcher
	Callback *callback.Sender
	Put      *http.Client // sends zips to url targets
	TTL      time.Duration
	Prefetch zip.Prefetch
	Now      func() time.Time
	Build    string
	// Service is set when the server runs on its own box: it then refuses
	// local files and reports less on /health.
	Service bool

	// Started and ConfigHash are reported by /health, so the app can tell
	// when a reload has taken effect.
	Started    time.Time
	ConfigHash string

	callbacks sync.WaitGroup
	active    atomic.Int64
}

// Active is the number of zips being streamed right now.
func (s *Server) Active() int64 { return s.active.Load() }

// WaitCallbacks waits for callbacks still being sent, or for ctx to end.
func (s *Server) WaitCallbacks(ctx context.Context) error {
	done := make(chan struct{})
	go func() { s.callbacks.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /zips", s.create)
	mux.HandleFunc("GET /zips/{id}", s.download)
	mux.HandleFunc("GET /health", s.health)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func refuse(w http.ResponseWriter, e *protocol.Error) {
	writeJSON(w, e.Status, map[string]string{"error": e.Code, "message": e.Message})
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		refuse(w, &protocol.Error{Status: 413, Code: protocol.CodeTooLarge, Message: "list over 64 MiB"})
		return
	}
	key, _ := protocol.KeyOf(body)
	app, ok := s.Apps[key]
	if !ok {
		refuse(w, &protocol.Error{Status: 401, Code: protocol.CodeUnknownKey, Message: "no app with key " + strconv.Quote(key)})
		return
	}
	if e := protocol.Verify(app.Secret, r.Header.Get(protocol.HeaderTimestamp), r.Header.Get(protocol.HeaderSignature), body, s.Now()); e != nil {
		refuse(w, e)
		return
	}
	list, e := protocol.Decode(body)
	if e != nil {
		refuse(w, e)
		return
	}
	if s.Service && usesPaths(list) {
		refuse(w, &protocol.Error{Status: 422, Code: protocol.CodeBadPath, Message: "this server is in service mode and can't read or write local files"})
		return
	}
	for _, f := range list.Files {
		if f.Path != "" {
			if e := fetch.CheckPath(f.Path, app.AllowedRoots); e != nil {
				refuse(w, e)
				return
			}
		}
	}
	for _, t := range []*protocol.Target{list.Cache, list.Save} {
		if t != nil && t.Path != "" {
			if e := target.CheckPath(t.Path, app.AllowedRoots); e != nil {
				refuse(w, e)
				return
			}
		}
	}
	sizes, e := s.Fetch.Sizes(r.Context(), list.Files)
	if e != nil {
		refuse(w, e)
		return
	}
	entries := entriesFor(list, sizes)
	id := newID()
	size := zip.PredictSize(entries, list.Comment)
	if list.Save != nil {
		s.save(w, r, list, sizes, size, id)
		return
	}
	if err := s.Store.Put(id, store.Entry{List: list, Sizes: sizes, Size: size, Secret: app.Secret}, s.TTL); err != nil {
		log.Printf("keep list %s: %v", id, err)
		refuse(w, &protocol.Error{Status: 500, Code: protocol.CodeServerError, Message: "couldn't keep the list"})
		return
	}
	writeJSON(w, http.StatusCreated, protocol.Reply{ID: id, Size: size, Sizes: sizes})
}

func usesPaths(list protocol.List) bool {
	for _, f := range list.Files {
		if f.Path != "" {
			return true
		}
	}
	for _, t := range []*protocol.Target{list.Cache, list.Save} {
		if t != nil && t.Path != "" {
			return true
		}
	}
	return false
}

func entriesFor(list protocol.List, sizes []int64) []zip.Entry {
	entries := make([]zip.Entry, 0, len(list.Files)+len(list.Directories))
	for i, f := range list.Files {
		entries = append(entries, zip.Entry{Name: f.Name, Size: sizes[i], Comment: f.Comment})
	}
	for _, d := range list.Directories {
		entries = append(entries, zip.Entry{Name: d, Dir: true})
	}
	return entries
}

func newID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func failed(msg string) *protocol.TargetResult {
	return &protocol.TargetResult{Status: protocol.StatusFailed, Error: &msg}
}

// openCache starts the cache copy, or says why there won't be one.
func (s *Server) openCache(ctx context.Context, t *protocol.Target, id string, size int64) (target.Writer, *protocol.TargetResult) {
	if msg := t.TooLarge(size); msg != nil {
		return nil, failed(*msg)
	}
	cw, err := target.Open(ctx, *t, id, size, s.Put)
	if err != nil {
		return nil, failed(err.Error())
	}
	return cw, nil
}

// finishCache commits the cache if it got the whole zip, and aborts it otherwise.
func finishCache(f *fanout, cs *sink, cw target.Writer, streamErr error) *protocol.TargetResult {
	switch {
	case !f.alive(cs):
		cw.Abort()
		return failed(cs.err.Error())
	case streamErr != nil:
		cw.Abort()
		return failed(streamErr.Error())
	}
	if err := cw.Commit(); err != nil {
		return failed(err.Error())
	}
	return &protocol.TargetResult{Status: protocol.StatusCompleted}
}

func (s *Server) download(w http.ResponseWriter, r *http.Request) {
	// The GET route also matches HEAD. A HEAD (a download manager, a link
	// checker) must not use up the one-time ID before the real download.
	if r.Method == http.MethodHead {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id := r.PathValue("id")
	e, ok := s.Store.Take(id)
	if !ok {
		http.Error(w, "not found or expired", http.StatusNotFound)
		return
	}
	s.active.Add(1)
	defer s.active.Add(-1)
	h := w.Header()
	h.Set("Content-Type", "application/zip")
	h.Set("Content-Disposition", ContentDisposition(e.List.Name))
	h.Set("Content-Length", strconv.FormatInt(e.Size, 10))
	h.Set("Pragma", "public")
	h.Set("Cache-Control", "public, must-revalidate")
	h.Set("Content-Transfer-Encoding", "binary")
	h.Set("X-Accel-Buffering", "no")
	h.Set("X-Zipstream-Server", s.Build)
	// Send headers now, so the download starts before the first file opens.
	w.WriteHeader(http.StatusOK)
	http.NewResponseController(w).Flush()

	// A cache outlives its visitor: when the visitor leaves, the zip keeps
	// going into the cache alone, so the next request finds it.
	base := r.Context()
	if e.List.Cache != nil {
		base = context.WithoutCancel(base)
	}
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	f := newFanout(cancel)
	visitor := f.add(w, false)
	var cw target.Writer
	var cs *sink
	var cache *protocol.TargetResult
	if e.List.Cache != nil {
		if cw, cache = s.openCache(ctx, e.List.Cache, id, e.Size); cw != nil {
			cs = f.add(cw, false)
		}
	}
	// Add the cache first: a visitor already gone is killed at once, and a
	// fanout with no sink left stops the stream.
	stop := context.AfterFunc(r.Context(), func() { f.kill(visitor, r.Context().Err()) })
	defer stop()

	start := time.Now()
	open := func(ctx context.Context, i int) (io.ReadCloser, error) { return s.Fetch.Open(ctx, e.List.Files[i]) }
	err := zip.Stream(ctx, f, entriesFor(e.List, e.Sizes), e.List.Comment, open, s.Prefetch)
	// The visitor got the zip if every byte was written to it, even if it
	// hung up straight after.
	got := err == nil && visitor.n == e.Size
	if got {
		http.NewResponseController(w).Flush()
	}
	if cs != nil {
		cache = finishCache(f, cs, cw, err)
	}

	cb := protocol.Callback{ID: id, Status: protocol.StatusCompleted, Bytes: visitor.n, Cache: cache}
	switch {
	case got:
	// The kill runs in its own goroutine, so the stream can see the visitor's
	// context end before the visitor is marked dead.
	case !f.alive(visitor) || r.Context().Err() != nil:
		cb.Status = protocol.StatusCancelled
	default:
		msg := "stream stopped"
		if err != nil {
			msg = err.Error()
		}
		cb.Status, cb.Error = protocol.StatusFailed, &msg
	}
	log.Printf("zip %s %s: %d of %d bytes, %d files in %s%s", id, cb.Status, visitor.n, e.Size, len(e.List.Files), time.Since(start), cacheLog(cache))
	if err != nil {
		log.Printf("zip %s: %v", id, err)
	}

	// Send the callback on its own, so neither a finished nor a failed download
	// waits on the app. run waits for these during shutdown.
	s.callbacks.Add(1)
	go func() {
		defer s.callbacks.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if cerr := s.Callback.Send(ctx, e.List.Callback, e.Secret, cb); cerr != nil {
			log.Printf("zip %s: %v", id, cerr)
		}
	}()
	if !got {
		// Headers are gone; a cut-off body is how the customer learns it failed.
		panic(http.ErrAbortHandler)
	}
}

// save writes the zip to list.Save and replies once it is there. If the app
// hangs up first, the save is cancelled and nothing appears.
func (s *Server) save(w http.ResponseWriter, r *http.Request, list protocol.List, sizes []int64, size int64, id string) {
	if msg := list.Save.TooLarge(size); msg != nil {
		refuse(w, &protocol.Error{Status: 422, Code: protocol.CodeTargetTooLarge, Message: *msg})
		return
	}
	s.active.Add(1)
	defer s.active.Add(-1)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	sw, err := target.Open(ctx, *list.Save, id, size, s.Put)
	if err != nil {
		refuse(w, &protocol.Error{Status: 502, Code: protocol.CodeSaveFailed, Message: err.Error()})
		return
	}
	f := newFanout(cancel)
	ss := f.add(sw, true)
	var cw target.Writer
	var cs *sink
	var cache *protocol.TargetResult
	if list.Cache != nil {
		if cw, cache = s.openCache(ctx, list.Cache, id, size); cw != nil {
			cs = f.add(cw, false)
		}
	}
	// Fail the next write as soon as the app leaves: copying a big local file
	// doesn't watch the context, and must not end in a rename. Registered
	// after the sinks are added, as an app already gone is killed at once.
	stop := context.AfterFunc(r.Context(), func() { f.kill(ss, r.Context().Err()) })
	defer stop()

	start := time.Now()
	open := func(ctx context.Context, i int) (io.ReadCloser, error) { return s.Fetch.Open(ctx, list.Files[i]) }
	err = zip.Stream(ctx, f, entriesFor(list, sizes), list.Comment, open, s.Prefetch)
	if err == nil && r.Context().Err() != nil {
		err = r.Context().Err()
	}
	if err == nil {
		err = sw.Commit()
	} else {
		sw.Abort()
	}
	if cs != nil {
		if err == nil {
			cache = finishCache(f, cs, cw, nil)
		} else {
			cw.Abort()
		}
	}
	if err != nil {
		log.Printf("save %s failed after %s: %v", id, time.Since(start), err)
		refuse(w, &protocol.Error{Status: 502, Code: protocol.CodeSaveFailed, Message: err.Error()})
		return
	}
	log.Printf("save %s completed: %d bytes, %d files in %s%s", id, size, len(list.Files), time.Since(start), cacheLog(cache))
	writeJSON(w, http.StatusCreated, protocol.Reply{ID: id, Size: size, Sizes: sizes, Cache: cache})
}

func cacheLog(c *protocol.TargetResult) string {
	switch {
	case c == nil:
		return ""
	case c.Error != nil:
		return "; cache " + c.Status + ": " + *c.Error
	}
	return "; cache " + c.Status
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if s.Service {
		// Public on a service box: say only what the app needs to check.
		writeJSON(w, http.StatusOK, map[string]any{"versions": []int{protocol.Version}, "build": s.Build})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"versions":    []int{protocol.Version},
		"build":       s.Build,
		"started_at":  s.Started.Format(time.RFC3339Nano),
		"config_hash": s.ConfigHash,
		"active":      s.active.Load(),
		"pid":         os.Getpid(),
	})
}
