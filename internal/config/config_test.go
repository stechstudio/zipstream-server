package config

import (
	"crypto/sha256"
	"encoding/hex"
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

func TestLoadHashesFileBytes(t *testing.T) {
	body := `{"apps":[{"key":"a","secret":"s"}]}` + "\n"
	c, err := Load(write(t, body))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(body))
	if c.Hash != hex.EncodeToString(sum[:]) {
		t.Fatalf("hash %q", c.Hash)
	}
}

func TestLoadReadsPendingDir(t *testing.T) {
	c, err := Load(write(t, `{"pending_dir":"/srv/z/pending","apps":[{"key":"a","secret":"s"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.PendingDir != "/srv/z/pending" {
		t.Fatalf("pending_dir %q", c.PendingDir)
	}
}

func TestListenSelectsServiceMode(t *testing.T) {
	c, err := Load(write(t, `{"listen":"127.0.0.1:8090","apps":[{"key":"a","secret":"s"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Service() || c.Socket != "" || c.Address() != "127.0.0.1:8090" {
		t.Fatalf("service %v socket %q address %q", c.Service(), c.Socket, c.Address())
	}
}

func TestSocketAndListenRefused(t *testing.T) {
	_, err := Load(write(t, `{"socket":"/x.sock","listen":"127.0.0.1:8090","apps":[{"key":"a","secret":"s"}]}`))
	if err == nil || !strings.Contains(err.Error(), "socket") || !strings.Contains(err.Error(), "listen") {
		t.Fatalf("err %v", err)
	}
}

func TestServiceModeRefusesAllowedRoots(t *testing.T) {
	_, err := Load(write(t, `{"listen":"127.0.0.1:8090","apps":[{"key":"a","secret":"s","allowed_roots":["/srv"]}]}`))
	if err == nil || !strings.Contains(err.Error(), "allowed_roots") {
		t.Fatalf("err %v", err)
	}
}

func TestNeitherKeepsDefaultSocket(t *testing.T) {
	c, err := Load(write(t, `{"apps":[{"key":"a","secret":"s"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Service() || c.Socket != "/run/zipstream/zipstream.sock" || c.Address() != c.Socket {
		t.Fatalf("service %v socket %q", c.Service(), c.Socket)
	}
}

func TestLoadReadsAllowPrivateAddresses(t *testing.T) {
	c, err := Load(write(t, `{"listen":"127.0.0.1:8090","allow_private_addresses":true,"apps":[{"key":"a","secret":"s"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.AllowPrivateAddresses {
		t.Fatal("allow_private_addresses not read")
	}
}
