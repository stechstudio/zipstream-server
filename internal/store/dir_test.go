package store

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

func newDir(t *testing.T, now func() time.Time) (*Dir, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pending")
	d, err := NewDir(path, now)
	if err != nil {
		t.Fatal(err)
	}
	return d, path
}

func files(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range es {
		names = append(names, e.Name())
	}
	return names
}

func TestDirTakeIsOneTime(t *testing.T) {
	d, path := newDir(t, time.Now)
	in := Entry{List: protocol.List{Name: "x.zip", Files: []protocol.File{{Name: "a", URL: "https://e/a"}}}, Sizes: []int64{5}, Size: 99, Secret: []byte("s")}
	if err := d.Put("a", in, time.Minute); err != nil {
		t.Fatal(err)
	}
	e, ok := d.Take("a")
	if !ok || e.List.Name != "x.zip" || e.Size != 99 || e.Sizes[0] != 5 || string(e.Secret) != "s" || e.List.Files[0].URL != "https://e/a" {
		t.Fatalf("got %+v %v", e, ok)
	}
	if _, ok := d.Take("a"); ok {
		t.Fatal("second take succeeded")
	}
	if _, ok := d.Take("missing"); ok {
		t.Fatal("missing id found")
	}
	if n := files(t, path); len(n) != 0 {
		t.Fatalf("left behind %v", n)
	}
}

func TestDirTakeExpired(t *testing.T) {
	now := time.Unix(1000, 0)
	d, _ := newDir(t, func() time.Time { return now })
	d.Put("a", Entry{}, 60*time.Second)
	now = now.Add(61 * time.Second)
	if _, ok := d.Take("a"); ok {
		t.Fatal("expired entry taken")
	}
}

func TestDirSweepsExpiredOnPutAndOpen(t *testing.T) {
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	d, path := newDir(t, clock)
	d.Put("a", Entry{}, time.Second)
	d.Put("b", Entry{}, time.Hour)
	now = now.Add(2 * time.Second)
	d.Put("c", Entry{}, time.Second)
	if n := files(t, path); len(n) != 2 {
		t.Fatalf("after put: %v", n)
	}
	now = now.Add(2 * time.Second)
	if _, err := NewDir(path, clock); err != nil {
		t.Fatal(err)
	}
	if n := files(t, path); len(n) != 1 || n[0] != "b.json" {
		t.Fatalf("after open: %v", n)
	}
}

func TestDirFileModes(t *testing.T) {
	d, path := newDir(t, time.Now)
	d.Put("a", Entry{}, time.Minute)
	st, _ := os.Stat(path)
	if st.Mode().Perm() != 0o700 {
		t.Fatalf("dir mode %o", st.Mode().Perm())
	}
	st, _ = os.Stat(filepath.Join(path, "a.json"))
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("file mode %o", st.Mode().Perm())
	}
}

func TestDirKeepsEmptyData(t *testing.T) {
	d, _ := newDir(t, time.Now)
	in := Entry{List: protocol.List{Files: []protocol.File{
		{Name: "empty", Data: []byte{}, HasData: true},
		{Name: "url", URL: "https://e/u"},
	}}}
	d.Put("a", in, time.Minute)
	e, ok := d.Take("a")
	if !ok {
		t.Fatal("not found")
	}
	if !e.List.Files[0].HasData || e.List.Files[1].HasData {
		t.Fatalf("HasData %v %v", e.List.Files[0].HasData, e.List.Files[1].HasData)
	}
}

func TestDirRejectsUnsafeIDs(t *testing.T) {
	d, _ := newDir(t, time.Now)
	if _, ok := d.Take("../etc/passwd"); ok {
		t.Fatal("took a path")
	}
}

func TestDirConcurrentTakeServesOnce(t *testing.T) {
	d, _ := newDir(t, time.Now)
	d.Put("a", Entry{Size: 1}, time.Minute)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok := d.Take("a"); ok {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d winners", wins.Load())
	}
}
