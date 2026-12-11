package store

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Dir keeps each entry in its own file, so every worker sharing the folder
// can serve a link another worker handed out.
//
// A file's modification time is set to its expiry, so a sweep needs only a
// directory listing and a stat per file.
type Dir struct {
	dir string
	now func() time.Time
}

type record struct {
	Expires time.Time `json:"expires"`
	Entry   Entry     `json:"entry"`
	// HasData is kept beside the entry: File.HasData isn't serialised, and
	// File.Data drops an empty slice, so neither survives the round trip.
	HasData []bool `json:"has_data"`
}

var safeID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// NewDir opens (creating if needed) a pending folder and sweeps it.
func NewDir(dir string, now func() time.Time) (*Dir, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	d := &Dir{dir: dir, now: now}
	d.sweep()
	return d, nil
}

func (d *Dir) Put(id string, e Entry, ttl time.Duration) error {
	if !safeID.MatchString(id) {
		return fmt.Errorf("bad id %q", id)
	}
	d.sweep()
	expires := d.now().Add(ttl)
	rec := record{Expires: expires, Entry: e}
	for _, f := range e.List.Files {
		rec.HasData = append(rec.HasData, f.HasData)
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(d.dir, ".put-*")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(b)
	cerr := tmp.Close()
	if werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Chtimes(tmp.Name(), expires, expires)
	}
	if werr == nil {
		werr = os.Rename(tmp.Name(), d.path(id))
	}
	if werr != nil {
		os.Remove(tmp.Name())
	}
	return werr
}

func (d *Dir) Take(id string) (Entry, bool) {
	if !safeID.MatchString(id) {
		return Entry{}, false
	}
	// Claim the file first: of several takers, only one rename succeeds.
	claimed := filepath.Join(d.dir, ".taken-"+id+"-"+randHex())
	if err := os.Rename(d.path(id), claimed); err != nil {
		return Entry{}, false
	}
	defer os.Remove(claimed)
	b, err := os.ReadFile(claimed)
	if err != nil {
		log.Printf("pending %s: %v", id, err)
		return Entry{}, false
	}
	var rec record
	if err := json.Unmarshal(b, &rec); err != nil {
		log.Printf("pending %s: %v", id, err)
		return Entry{}, false
	}
	if d.now().After(rec.Expires) {
		return Entry{}, false
	}
	for i := range rec.Entry.List.Files {
		rec.Entry.List.Files[i].HasData = i < len(rec.HasData) && rec.HasData[i]
	}
	return rec.Entry, true
}

func (d *Dir) path(id string) string { return filepath.Join(d.dir, id+".json") }

// sweep deletes expired entries, and claim or temp files a crashed worker
// left behind.
func (d *Dir) sweep() {
	es, err := os.ReadDir(d.dir)
	if err != nil {
		log.Printf("sweep %s: %v", d.dir, err)
		return
	}
	now := d.now()
	for _, e := range es {
		info, err := e.Info()
		if err != nil {
			continue
		}
		stale := false
		if strings.HasPrefix(e.Name(), ".") {
			// A take reads and deletes its claim at once; a put renames its
			// temp file at once. Older than an hour means a crash.
			stale = now.Sub(info.ModTime()) > time.Hour && info.ModTime().Before(now)
		} else if strings.HasSuffix(e.Name(), ".json") {
			stale = now.After(info.ModTime())
		}
		if stale {
			os.Remove(filepath.Join(d.dir, e.Name()))
		}
	}
}

func randHex() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
