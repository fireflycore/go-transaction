package transaction_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Keep this guard in the foundation module, including its tests and module requirements.
// An adapter subdirectory would still introduce a dependency for every consumer of this module.
func TestFoundationHasNoEcosystemProtocolDependency(t *testing.T) {
	forbidden := func(path string) bool {
		return strings.HasPrefix(path, "buf.build/") || strings.HasPrefix(path, "github.com/lhdht/") ||
			strings.HasPrefix(path, "google.golang.org/protobuf") || strings.HasPrefix(path, "google.golang.org/grpc")
	}
	if err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if strings.HasPrefix(entry.Name(), ".") && path != "." {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if forbidden(importPath) {
				t.Errorf("%s imports ecosystem protocol %s", path, importPath)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	module, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range strings.Fields(string(module)) {
		if forbidden(strings.Trim(field, `"`)) {
			t.Errorf("go.mod includes ecosystem dependency %s", field)
		}
	}
}
