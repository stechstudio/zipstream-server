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
	TTL      time.Duration
	Prefetch zip.Prefetch
	Now      func() time.Time
	Build    string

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
	for _, f := range list.Files {
		if f.Path != "" {
			if e := fetch.CheckPath(f.Path, app.AllowedRoots); e != nil {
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
	if err := s.Store.Put(id, store.Entry{List: list, Sizes: sizes, Size: size, Secret: app.Secret}, s.TTL); err != nil {
		log.Printf("keep list %s: %v", id, err)
		refuse(w, &protocol.Error{Status: 500, Code: protocol.CodeServerError, Message: "couldn't keep the list"})
		return
	}
	writeJSON(w, http.StatusCreated, protocol.Reply{ID: id, Size: size, Sizes: sizes})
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

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func (s *Server) download(w http.ResponseWriter, r *http.Request) {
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

	start := time.Now()
	cw := &countingWriter{w: w}
	open := func(ctx context.Context, i int) (io.ReadCloser, error) { return s.Fetch.Open(ctx, e.List.Files[i]) }
	err := zip.Stream(r.Context(), cw, entriesFor(e.List, e.Sizes), e.List.Comment, open, s.Prefetch)
	if err == nil {
		http.NewResponseController(w).Flush()
	}

	cb := protocol.Callback{ID: id, Status: protocol.StatusCompleted, Bytes: cw.n}
	switch {
	case err != nil && r.Context().Err() != nil:
		cb.Status = protocol.StatusCancelled
	case err != nil:
		msg := err.Error()
		cb.Status, cb.Error = protocol.StatusFailed, &msg
	}
	log.Printf("zip %s %s: %d of %d bytes, %d files in %s", id, cb.Status, cw.n, e.Size, len(e.List.Files), time.Since(start))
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
	if err != nil {
		// Headers are gone; a cut-off body is how the customer learns it failed.
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"versions":    []int{protocol.Version},
		"build":       s.Build,
		"started_at":  s.Started.Format(time.RFC3339Nano),
		"config_hash": s.ConfigHash,
		"active":      s.active.Load(),
		"pid":         os.Getpid(),
	})
}
