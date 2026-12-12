package server

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
	"github.com/stechstudio/zipstream-server/internal/store"
)

func newService(t *testing.T) string {
	hs, s := newServerAndStruct(t, "", store.NewMemory(time.Now))
	s.Service = true
	s.Apps = map[string]App{"app1": {Key: "app1", Secret: secret}}
	return hs.URL
}

func refusal(res *http.Response, body []byte) (int, string, string) {

	var e struct{ Error, Message string }
	json.Unmarshal(body, &e)
	return res.StatusCode, e.Error, e.Message
}

func TestServiceRefusesPathSource(t *testing.T) {
	p := filepath.Join(t.TempDir(), "a.txt")
	os.WriteFile(p, []byte("x"), 0o644)
	base := newService(t)
	status, code, msg := refusal(post(t, base, map[string]any{"v": 1, "key": "app1",
		"files": []map[string]any{{"name": "a", "path": p}}}, secret))
	if status != 422 || code != protocol.CodeBadPath || !strings.Contains(msg, "service mode") {
		t.Fatalf("%d %s %s", status, code, msg)
	}
}

func TestServiceRefusesPathTargets(t *testing.T) {
	base := newService(t)
	files := []map[string]any{{"name": "a", "data": []byte("x")}}
	for _, field := range []string{"cache", "save"} {
		status, code, msg := refusal(post(t, base, map[string]any{"v": 1, "key": "app1", "files": files,
			field: map[string]any{"path": filepath.Join(t.TempDir(), "z.zip")}}, secret))
		if status != 422 || code != protocol.CodeBadPath || !strings.Contains(msg, "service mode") {
			t.Errorf("%s: %d %s %s", field, status, code, msg)
		}
	}
}

func healthKeys(t *testing.T, base string) []string {
	res, err := http.Get(base + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var h map[string]any
	json.NewDecoder(res.Body).Decode(&h)
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestServiceHealthIsMinimal(t *testing.T) {
	if got := strings.Join(healthKeys(t, newService(t)), ","); got != "build,versions" {
		t.Fatalf("service health keys %s", got)
	}
	if got := len(healthKeys(t, newServer(t, t.TempDir()).URL)); got != 6 {
		t.Fatalf("local health has %d keys, want 6", got)
	}
}

func TestHeadDoesNotTakeTheID(t *testing.T) {
	hs := newServer(t, t.TempDir())
	_, body := post(t, hs.URL, map[string]any{"v": 1, "key": "app1", "files": []map[string]any{{"name": "a", "data": []byte("x")}}}, secret)
	var reply protocol.Reply
	json.Unmarshal(body, &reply)
	head, err := http.Head(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	head.Body.Close()
	if head.StatusCode != 405 || head.Header.Get("Allow") != "GET" {
		t.Fatalf("HEAD: %d Allow %q", head.StatusCode, head.Header.Get("Allow"))
	}
	get, err := http.Get(hs.URL + "/zips/" + reply.ID)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := io.Copy(io.Discard, get.Body)
	get.Body.Close()
	if get.StatusCode != 200 || n != reply.Size {
		t.Fatalf("GET after HEAD: %d, %d bytes", get.StatusCode, n)
	}
}
