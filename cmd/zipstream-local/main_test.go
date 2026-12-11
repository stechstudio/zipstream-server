package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/config"
)

func TestRunServesOnSocket(t *testing.T) {
	dir, _ := os.MkdirTemp("/tmp", "zs") // short path: macOS caps socket paths at 104 bytes
	defer os.RemoveAll(dir)
	sock := filepath.Join(dir, "z.sock")
	os.WriteFile(sock, nil, 0o600) // a stale file from a crash must not block startup
	cfg := config.Config{Socket: sock, SocketMode: "0660", Apps: []config.AppConfig{{Key: "a", Secret: "s"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg, "test") }()

	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}}
	var res *http.Response
	var err error
	for i := 0; i < 50; i++ {
		if res, err = client.Get("http://zipstream/health"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("health: %v", err)
	}
	res.Body.Close()
	st, _ := os.Stat(sock)
	if st.Mode().Perm() != 0o660 {
		t.Fatalf("mode %o", st.Mode().Perm())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
	if _, err := client.Get("http://zipstream/health"); err == nil {
		t.Fatal("still serving after cancel")
	}
}
