package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, body string) string {
	p := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(p, []byte(body), 0o600)
	return p
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load(write(t, `{"apps":[{"key":"app1","secret":"s","allowed_roots":["/srv/app/storage"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Socket != "/run/zipstream/zipstream.sock" || c.SocketMode != "0660" || c.Prefetch.Depth != 16 || c.Prefetch.BudgetMB != 8 {
		t.Fatalf("defaults %+v", c)
	}
	if c.Apps[0].Key != "app1" || c.Apps[0].Secret != "s" || c.Apps[0].AllowedRoots[0] != "/srv/app/storage" {
		t.Fatalf("app %+v", c.Apps[0])
	}
}

func TestLoadRejects(t *testing.T) {
	cases := map[string]string{
		"no apps":       `{"apps":[]}`,
		"duplicate key": `{"apps":[{"key":"a","secret":"s"},{"key":"a","secret":"t"}]}`,
		"empty secret":  `{"apps":[{"key":"a","secret":""}]}`,
		"empty key":     `{"apps":[{"key":"","secret":"s"}]}`,
		"unknown field": `{"apps":[{"key":"a","secret":"s"}],"sockett":"/x"}`,
		"bad mode":      `{"socket_mode":"rw","apps":[{"key":"a","secret":"s"}]}`,
	}
	for name, body := range cases {
		if _, err := Load(write(t, body)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.json")); err == nil || !strings.Contains(err.Error(), "missing.json") {
		t.Errorf("missing file: %v", err)
	}
}
