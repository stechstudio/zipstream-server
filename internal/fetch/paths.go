package fetch

import (
	"os"
	"path/filepath"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// CheckPath refuses p unless, with links resolved, it is a regular file
// inside one of roots.
func CheckPath(p string, roots []string) *protocol.Error {
	refuse := &protocol.Error{Status: 422, Code: protocol.CodeBadPath, Message: p + " is not inside an allowed root"}
	real, err := filepath.EvalSymlinks(p)
	if err != nil {
		return refuse
	}
	if st, err := os.Stat(real); err != nil || !st.Mode().IsRegular() {
		return refuse
	}
	for _, root := range roots {
		r, err := filepath.EvalSymlinks(root)
		if err != nil {
			continue
		}
		r = filepath.Clean(r)
		if rel, err := filepath.Rel(r, real); err == nil && filepath.IsLocal(rel) {
			return nil
		}
	}
	return refuse
}
