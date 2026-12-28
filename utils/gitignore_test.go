package utils

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestFindGitIgnoredFiles(t *testing.T) {
	dir := t.TempDir()
	git := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	write := func(name string, content string) {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}

	git("init")
	write(".gitignore", "*.log\nbuild/\n")
	ignored := []string{"plain.log", "has space.log", "café.log", "sub/a.log"}
	kept := []string{"normal.txt", "sub/normal.txt", "tracked.log"}
	for _, name := range append(append([]string{}, ignored...), kept...) {
		write(name, "")
	}
	write("build/output", "")
	git("add", "-f", "tracked.log") // tracked files are kept even if they match a pattern

	gitIgnored := make(map[string]struct{})
	findGitIgnoredFiles(dir, gitIgnored)

	for _, name := range append(ignored, "build") {
		if _, ok := gitIgnored[filepath.Join(dir, name)]; !ok {
			t.Errorf("%q should be ignored", name)
		}
	}
	for _, name := range append(kept, "sub", ".") {
		if _, ok := gitIgnored[filepath.Join(dir, name)]; ok {
			t.Errorf("%q should not be ignored", name)
		}
	}
}
