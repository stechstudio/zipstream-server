package server

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
	"github.com/stechstudio/zipstream-server/internal/store"
)

func TestSaveLocal(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello world"), 0o644)
	out := filepath.Join(root, "out/save.zip")
	rec, cbURL := newRecorder(t)
	hs := newServer(t, root)
	res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "callback": cbURL,
		"files": []map[string]any{{"name": "a.txt", "path": filepath.Join(root, "a.txt")}},
		"save":  map[string]any{"path": out}}, secret)
	if res.StatusCode != 201 {
		t.Fatalf("%d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	st, err := os.Stat(out)
	if err != nil || st.Size() != reply.Size {
		t.Fatalf("saved file %v %v, want %d bytes", st, err, reply.Size)
	}
	zr, err := zip.OpenReader(out)
	if err != nil || len(zr.File) != 1 || zr.File[0].Name != "a.txt" {
		t.Fatalf("zip %v %v", zr, err)
	}
	zr.Close()
	noParts(t, filepath.Dir(out))
	select {
	case cb := <-rec.ch:
		t.Fatalf("a save sent a callback: %+v", cb)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestSavePut(t *testing.T) {
	src := sources(t)
	s3, got := putRecorder(t, 200)
	hs := newServer(t, t.TempDir())
	res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1",
		"files": []map[string]any{{"name": "a", "url": src.URL + "/a", "size": 11}},
		"save":  map[string]any{"url": s3.URL + "/k.zip?sig=1", "headers": map[string]string{"Content-Type": "application/zip"}}}, secret)
	if res.StatusCode != 201 {
		t.Fatalf("%d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	var r putRecord
	select {
	case r = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("no PUT")
	}
	if int64(len(r.body)) != reply.Size || r.header.Get("Content-Type") != "application/zip" {
		t.Fatalf("PUT got %d bytes, %v", len(r.body), r.header)
	}
}

func TestSaveTooLarge(t *testing.T) {
	src := sources(t)
	s3, got := putRecorder(t, 200)
	root := t.TempDir()
	hs := newServer(t, root)
	for _, tg := range []map[string]any{
		{"path": filepath.Join(root, "out.zip"), "max_size": 1},
		{"url": s3.URL, "max_size": 1},
	} {
		res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1",
			"files": []map[string]any{{"name": "a", "url": src.URL + "/a", "size": 11}},
			"save":  tg}, secret)
		if res.StatusCode != 422 || !strings.Contains(string(body), protocol.CodeTargetTooLarge) {
			t.Errorf("%v: %d %s", tg, res.StatusCode, body)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "out.zip")); !os.IsNotExist(err) {
		t.Error("file written")
	}
	noParts(t, root)
	select {
	case <-got:
		t.Error("PUT sent")
	default:
	}
}

func TestSaveSourceFailureLeavesNothing(t *testing.T) {
	src := sources(t)
	root := t.TempDir()
	out := filepath.Join(root, "out.zip")
	hs := newServer(t, root)
	res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1",
		"files": []map[string]any{
			{"name": "a", "url": src.URL + "/a", "size": 11},
			{"name": "b", "url": src.URL + "/gone", "size": 5},
		},
		"save": map[string]any{"path": out}}, secret)
	if res.StatusCode != 502 || !strings.Contains(string(body), protocol.CodeSaveFailed) {
		t.Fatalf("%d %s", res.StatusCode, body)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Error("file written")
	}
	noParts(t, root)
}

func TestSaveCancelledMidFileLeavesNothing(t *testing.T) {
	root := t.TempDir()
	big := filepath.Join(root, "big.bin")
	f, _ := os.Create(big)
	f.Truncate(256 << 20)
	f.Close()
	out := filepath.Join(root, "out/save.zip")
	hs, s := newServerAndStruct(t, root, store.NewMemory(time.Now))

	body, _ := json.Marshal(map[string]any{"v": 1, "key": "app1",
		"files": []map[string]any{{"name": "big.bin", "path": big}},
		"save":  map[string]any{"path": out}})
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", hs.URL+"/zips", strings.NewReader(string(body)))
	ts := time.Now().Unix()
	req.Header.Set(protocol.HeaderTimestamp, itoa(ts))
	req.Header.Set(protocol.HeaderSignature, protocol.Sign(secret, ts, body))
	done := make(chan struct{})
	go func() { http.DefaultClient.Do(req); close(done) }()

	seen := false
	for i := 0; i < 5000 && !seen; i++ {
		m, _ := filepath.Glob(filepath.Join(root, "out/*.part-*"))
		if seen = len(m) > 0; !seen {
			time.Sleep(time.Millisecond)
		}
	}
	if !seen {
		t.Fatal("the save never started")
	}
	cancel()
	<-done
	for i := 0; i < 250 && s.Active() != 0; i++ {
		time.Sleep(20 * time.Millisecond)
	}
	if s.Active() != 0 {
		t.Fatal("save still running")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Error("file appeared after the caller gave up")
	}
	noParts(t, filepath.Dir(out))
}

func TestSaveWithCacheFailure(t *testing.T) {
	src := sources(t)
	refuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer refuse.Close()
	root := t.TempDir()
	out := filepath.Join(root, "out.zip")
	hs := newServer(t, root)
	res, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1",
		"files": []map[string]any{{"name": "a", "url": src.URL + "/a", "size": 11}},
		"save":  map[string]any{"path": out},
		"cache": map[string]any{"url": refuse.URL}}, secret)
	if res.StatusCode != 201 {
		t.Fatalf("%d %s", res.StatusCode, body)
	}
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	if reply.Cache == nil || reply.Cache.Status != protocol.StatusFailed || reply.Cache.Error == nil {
		t.Fatalf("reply cache %+v", reply.Cache)
	}
	if _, err := os.Stat(out); err != nil {
		t.Errorf("saved file: %v", err)
	}
}

// The app can be gone before save starts streaming. The save must fail
// cleanly, with no data race between the kill and adding the cache sink.
func TestSaveWithCacheWhenCallerIsGoneBeforeStart(t *testing.T) {
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.txt"), []byte("hello"), 0o644)
	_, s := newServerAndStruct(t, root, store.NewMemory(time.Now))
	body, _ := json.Marshal(map[string]any{"v": 1, "key": "app1", "callback": "http://127.0.0.1:9/cb",
		"files": []map[string]any{{"name": "a.txt", "path": filepath.Join(root, "a.txt")}},
		"save":  map[string]any{"path": filepath.Join(root, "out/save.zip")},
		"cache": map[string]any{"path": filepath.Join(root, "out/cache.zip")}})

	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest("POST", "/zips", bytes.NewReader(body)).WithContext(ctx)
		ts := time.Now().Unix()
		req.Header.Set(protocol.HeaderTimestamp, strconv.FormatInt(ts, 10))
		req.Header.Set(protocol.HeaderSignature, protocol.Sign(secret, ts, body))
		rec := httptest.NewRecorder()
		s.Routes().ServeHTTP(rec, req)
		if rec.Code != 502 {
			t.Fatalf("status %d %s, want 502", rec.Code, rec.Body)
		}
	}
	for _, p := range []string{"out/save.zip", "out/cache.zip"} {
		if _, err := os.Stat(filepath.Join(root, p)); err == nil {
			t.Errorf("%s exists after the caller left", p)
		}
	}
	noParts(t, filepath.Join(root, "out"))
}
