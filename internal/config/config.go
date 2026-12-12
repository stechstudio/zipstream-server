// Package config reads /etc/zipstream/config.json.
package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
)

type AppConfig struct {
	Key          string   `json:"key"`
	Secret       string   `json:"secret"`
	AllowedRoots []string `json:"allowed_roots"`
}

type Config struct {
	Socket     string `json:"socket"`
	SocketMode string `json:"socket_mode"`
	// Listen is a TCP host:port. Setting it instead of Socket puts the server
	// in service mode: on its own box behind a proxy, with no local files and
	// no outgoing connections to private addresses.
	Listen string `json:"listen"`
	// AllowPrivateAddresses turns the private-address check off. For tests
	// and local development only.
	AllowPrivateAddresses bool `json:"allow_private_addresses"`

	PendingDir string      `json:"pending_dir"` // empty keeps pending lists in memory
	Apps       []AppConfig `json:"apps"`
	Prefetch   struct {
		Depth    int `json:"depth"`
		BudgetMB int `json:"budget_mb"`
	} `json:"prefetch"`

	// Hash is the SHA-256 of the file's bytes, so a caller can tell which
	// config a running server loaded.
	Hash string `json:"-"`
}

// Service reports whether the server runs in service mode.
func (c Config) Service() bool { return c.Listen != "" }

// Address is where the server listens: the TCP address or the socket path.
func (c Config) Address() string {
	if c.Service() {
		return c.Listen
	}
	return c.Socket
}

// Mode parses SocketMode as octal.
func (c Config) Mode() (os.FileMode, error) {
	m, err := strconv.ParseUint(c.SocketMode, 8, 32)
	if err != nil {
		return 0, fmt.Errorf("socket_mode %q is not an octal mode like 0660", c.SocketMode)
	}
	return os.FileMode(m), nil
}

// Load reads and checks a config file, filling in defaults.
func Load(path string) (Config, error) {
	var c Config
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	sum := sha256.Sum256(b)
	c.Hash = hex.EncodeToString(sum[:])
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, fmt.Errorf("%s: %w", path, err)
	}
	if c.Socket != "" && c.Listen != "" {
		return c, fmt.Errorf("%s: set socket or listen, not both", path)
	}
	if !c.Service() {
		if c.Socket == "" {
			c.Socket = "/run/zipstream/zipstream.sock"
		}
		if c.SocketMode == "" {
			c.SocketMode = "0660"
		}
		if _, err := c.Mode(); err != nil {
			return c, fmt.Errorf("%s: %w", path, err)
		}
	}
	if c.Prefetch.Depth == 0 {
		c.Prefetch.Depth = 16
	}
	if c.Prefetch.BudgetMB == 0 {
		c.Prefetch.BudgetMB = 8
	}
	if len(c.Apps) == 0 {
		return c, fmt.Errorf("%s: no apps configured", path)
	}
	seen := map[string]bool{}
	for _, a := range c.Apps {
		if a.Key == "" || a.Secret == "" {
			return c, fmt.Errorf("%s: every app needs a key and a secret", path)
		}
		if seen[a.Key] {
			return c, fmt.Errorf("%s: app key %q appears twice", path, a.Key)
		}
		if c.Service() && len(a.AllowedRoots) > 0 {
			return c, fmt.Errorf("%s: app %q has allowed_roots, but a server with listen set reads no local files", path, a.Key)
		}
		seen[a.Key] = true
	}
	return c, nil
}
