package repository

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type Layout string

const (
	LayoutV2 Layout = "v2"
)

func (l Layout) Validate() error {
	switch l {
	case LayoutV2:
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

func (p Paths) RetentionDirectory(maintenanceID MaintenanceID) (string, error) {
	if err := maintenanceID.Validate(); err != nil {
		return "", err
	}
	return filepath.Join(p.Maintenance, "retention", string(maintenanceID)), nil
}

func (p Paths) RetentionIntent(maintenanceID MaintenanceID, attempt int) (string, error) {
	directory, err := p.RetentionDirectory(maintenanceID)
	if err != nil {
		return "", err
	}
	if err := ValidateRetentionAttempt(attempt); err != nil {
		return "", err
	}
	return filepath.Join(directory, fmt.Sprintf("attempt-%d-intent.json", attempt)), nil
}

func (p Paths) RetentionResult(maintenanceID MaintenanceID, attempt int) (string, error) {
	directory, err := p.RetentionDirectory(maintenanceID)
	if err != nil {
		return "", err
	}
	if err := ValidateRetentionAttempt(attempt); err != nil {
		return "", err
	}
	return filepath.Join(directory, fmt.Sprintf("attempt-%d-result.json", attempt)), nil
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
