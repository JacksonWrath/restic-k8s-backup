package repository

import (
	"os"
	"path/filepath"
	"testing"
)

func TestV2LayoutSeparatesFormerLegacyCollision(t *testing.T) {
	t.Parallel()

	left := Source{Scope: "homelab", Namespace: "a-b", PVC: "c"}
	right := Source{Scope: "homelab", Namespace: "a", PVC: "b-c"}
	leftV2, err := Resolve("/mnt/restic-nfs", left, LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	rightV2, err := Resolve("/mnt/restic-nfs", right, LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if leftV2.Repository == rightV2.Repository {
		t.Fatalf("v2 paths collided at %q", leftV2.Repository)
	}

	collisions, err := LegacyCollisions("/mnt/restic-nfs", []Source{left, right})
	if err != nil {
		t.Fatal(err)
	}
	legacyPath := "/mnt/restic-nfs/a-b-c"
	if len(collisions[legacyPath]) != 2 {
		t.Fatalf("legacy collision = %#v, want both sources at %q", collisions, legacyPath)
	}
}

func TestResolveRejectsInvalidComponentsAndLayouts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		root   string
		source Source
		layout Layout
	}{
		{root: "relative", source: testSource, layout: LayoutV2},
		{root: "/mnt/../mnt/restic", source: testSource, layout: LayoutV2},
		{root: "/mnt/restic", source: Source{Scope: "../escape", Namespace: "apps", PVC: "data"}, layout: LayoutV2},
		{root: "/mnt/restic", source: Source{Scope: "scope", Namespace: "Apps", PVC: "data"}, layout: LayoutV2},
		{root: "/mnt/restic", source: testSource, layout: "future"},
	}
	for _, test := range tests {
		if _, err := Resolve(test.root, test.source, test.layout); err == nil {
			t.Errorf("Resolve(%q, %#v, %q) unexpectedly succeeded", test.root, test.source, test.layout)
		}
	}
}

func TestValidateNoSymlinksRejectsExistingSymlinkAncestor(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	paths, err := Resolve(root, testSource, LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(paths.SourceRoot), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), paths.SourceRoot); err != nil {
		t.Fatal(err)
	}
	if err := ValidateNoSymlinks(paths); err == nil {
		t.Fatal("ValidateNoSymlinks accepted symlinked source root")
	}
}
