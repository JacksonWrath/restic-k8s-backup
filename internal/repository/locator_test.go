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

}

func TestRetentionLedgerPathsSeparateMaintenanceAndAttempts(t *testing.T) {
	t.Parallel()
	paths, err := Resolve("/mnt/restic-nfs", testSource, LayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	first := MaintenanceID(testPipelineID)
	second := MaintenanceID("20260803t120000.000000000z-fedcba9876543210")
	firstIntent, err := paths.RetentionIntent(first, 1)
	if err != nil {
		t.Fatal(err)
	}
	firstResult, _ := paths.RetentionResult(first, 1)
	secondAttempt, _ := paths.RetentionIntent(first, 2)
	secondAction, _ := paths.RetentionIntent(second, 1)
	seen := map[string]bool{firstIntent: true, firstResult: true, secondAttempt: true, secondAction: true}
	if len(seen) != 4 {
		t.Fatalf("retention paths are not distinct: %#v", seen)
	}
	if _, err := paths.RetentionIntent("../escape", 1); err == nil {
		t.Fatal("retention path accepted traversal maintenance ID")
	}
	if _, err := paths.RetentionResult(first, 3); err == nil {
		t.Fatal("retention path accepted unsupported attempt")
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
