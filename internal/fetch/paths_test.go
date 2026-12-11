package fetch

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

func TestCheckPath(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	sibling := filepath.Join(base, "rootX")
	os.MkdirAll(filepath.Join(root, "sub"), 0o755)
	os.MkdirAll(sibling, 0o755)
	inside := filepath.Join(root, "sub", "in.txt")
	outside := filepath.Join(base, "out.txt")
	os.WriteFile(inside, []byte("x"), 0o644)
	os.WriteFile(outside, []byte("x"), 0o644)
	os.WriteFile(filepath.Join(sibling, "s.txt"), []byte("x"), 0o644)
	os.Symlink(outside, filepath.Join(root, "link.txt"))

	ok := func(p string, roots []string) {
		t.Helper()
		if err := CheckPath(p, roots); err != nil {
			t.Fatalf("%s refused: %v", p, err)
		}
	}
	bad := func(p string, roots []string) {
		t.Helper()
		err := CheckPath(p, roots)
		if err == nil || err.Code != protocol.CodeBadPath || err.Status != 422 {
			t.Fatalf("%s allowed: %v", p, err)
		}
	}
	ok(inside, []string{root})
	ok(inside, []string{root + "/"})
	bad(filepath.Join(root, "..", "out.txt"), []string{root})
	bad(filepath.Join(root, "link.txt"), []string{root})
	bad(filepath.Join(sibling, "s.txt"), []string{root})
	bad(filepath.Join(root, "missing.txt"), []string{root})
	bad(inside, nil)
}
