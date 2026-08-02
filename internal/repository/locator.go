package repository

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Layout string

const (
	LayoutV2       Layout = "v2"
	LayoutLegacyV1 Layout = "legacy-v1"
)

func (l Layout) Validate() error {
	switch l {
	case LayoutV2, LayoutLegacyV1:
		return nil
	default:
		return fmt.Errorf("unsupported repository layout %q", l)
	}
}

type Paths struct {
	MountRoot        string
	SourceRoot       string
	Repository       string
	Metadata         string
	RepositoryRecord string
	HEAD             string
	Commits          string
	Pending          string
	Maintenance      string
	WriterLock       string
}

func Resolve(mountRoot string, source Source, layout Layout) (Paths, error) {
	if err := source.Validate(); err != nil {
		return Paths{}, err
	}
	if err := layout.Validate(); err != nil {
		return Paths{}, err
	}
	if mountRoot == "" || !filepath.IsAbs(mountRoot) || filepath.Clean(mountRoot) != mountRoot || strings.ContainsRune(mountRoot, '\x00') {
		return Paths{}, fmt.Errorf("mount root must be a non-empty canonical absolute path")
	}

	sourceRoot := filepath.Join(mountRoot, "restic-k8s-backup", "v2", string(source.Scope), source.Namespace, source.PVC)
	repositoryPath := filepath.Join(sourceRoot, "repository")
	if layout == LayoutLegacyV1 {
		repositoryPath = filepath.Join(mountRoot, source.Namespace+"-"+source.PVC)
	}
	metadata := filepath.Join(sourceRoot, "metadata")
	return Paths{
		MountRoot:        mountRoot,
		SourceRoot:       sourceRoot,
		Repository:       repositoryPath,
		Metadata:         metadata,
		RepositoryRecord: filepath.Join(metadata, "repository.json"),
		HEAD:             filepath.Join(metadata, "HEAD.json"),
		Commits:          filepath.Join(metadata, "commits"),
		Pending:          filepath.Join(metadata, "pending"),
		Maintenance:      filepath.Join(metadata, "maintenance"),
		WriterLock:       filepath.Join(metadata, "writer.lock"),
	}, nil
}

func ValidateNoSymlinks(paths Paths) error {
	for _, target := range []string{paths.Repository, paths.Metadata} {
		if err := validateExistingPathNoSymlinks(paths.MountRoot, target); err != nil {
			return err
		}
	}
	return nil
}

func validateExistingPathNoSymlinks(root, target string) error {
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("path %q escapes mount root %q", target, root)
	}
	current := root
	components := []string{"."}
	if rel != "." {
		components = append(components, strings.Split(rel, string(filepath.Separator))...)
	}
	for _, component := range components {
		if component != "." {
			current = filepath.Join(current, component)
		}
		info, statErr := os.Lstat(current)
		if os.IsNotExist(statErr) {
			return nil
		}
		if statErr != nil {
			return fmt.Errorf("inspect repository path %q: %w", current, statErr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("repository path %q contains a symlink", current)
		}
	}
	return nil
}

func LegacyCollisions(mountRoot string, sources []Source) (map[string][]Source, error) {
	byPath := make(map[string]map[Source]struct{})
	for _, source := range sources {
		paths, err := Resolve(mountRoot, source, LayoutLegacyV1)
		if err != nil {
			return nil, err
		}
		if byPath[paths.Repository] == nil {
			byPath[paths.Repository] = make(map[Source]struct{})
		}
		byPath[paths.Repository][source] = struct{}{}
	}
	collisions := make(map[string][]Source)
	for path, unique := range byPath {
		if len(unique) < 2 {
			continue
		}
		for source := range unique {
			collisions[path] = append(collisions[path], source)
		}
		sort.Slice(collisions[path], func(i, j int) bool {
			left, right := collisions[path][i], collisions[path][j]
			if left.Scope != right.Scope {
				return left.Scope < right.Scope
			}
			if left.Namespace != right.Namespace {
				return left.Namespace < right.Namespace
			}
			return left.PVC < right.PVC
		})
	}
	return collisions, nil
}
