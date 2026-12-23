package desc

import (
	"os"
	"path/filepath"
	"testing"
)

// Every description in examples/ is valid, so the README never points at a broken one.
func TestExamplesAreValid(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "examples", "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no examples found: %v", err)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, issues := parse(t, string(raw), "token", "app_token", "user", "password"); len(issues) > 0 {
			t.Errorf("%s: %+v", filepath.Base(path), issues)
		}
	}
}
