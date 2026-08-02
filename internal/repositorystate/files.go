package repositorystate

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type fileStore struct {
	mountRoot string
}

func (s fileStore) ensureDir(path string) error {
	relative, err := filepath.Rel(s.mountRoot, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("directory %q escapes repository mount root", path)
	}
	current := s.mountRoot
	if err := requireDirectoryNoSymlink(current); err != nil {
		return err
	}
	if relative == "." {
		return nil
	}
	for _, component := range strings.Split(relative, string(filepath.Separator)) {
		current = filepath.Join(current, component)
		if err := os.Mkdir(current, 0o700); err != nil && !os.IsExist(err) {
			return fmt.Errorf("create repository-state directory %q: %w", current, err)
		}
		if err := requireDirectoryNoSymlink(current); err != nil {
			return err
		}
	}
	return nil
}

func requireDirectoryNoSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("inspect repository-state directory %q: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("repository-state path %q must be a real directory, not a symlink or other file", path)
	}
	return nil
}

func (s fileStore) read(path string) ([]byte, error) {
	if err := s.requireRegularFile(path); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read repository-state file %q: %w", path, err)
	}
	return data, nil
}

func (s fileStore) requireRegularFile(path string) error {
	if err := s.ensureExistingParentsNoSymlink(path); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("repository-state path %q must be a regular file", path)
	}
	return nil
}

func (s fileStore) ensureExistingParentsNoSymlink(path string) error {
	parent := filepath.Dir(path)
	relative, err := filepath.Rel(s.mountRoot, parent)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("path %q escapes repository mount root", path)
	}
	current := s.mountRoot
	if err := requireDirectoryNoSymlink(current); err != nil {
		return err
	}
	if relative == "." {
		return nil
	}
	for _, component := range strings.Split(relative, string(filepath.Separator)) {
		current = filepath.Join(current, component)
		if err := requireDirectoryNoSymlink(current); err != nil {
			return err
		}
	}
	return nil
}

func (s fileStore) createOnly(path string, data []byte) error {
	if err := s.ensureDir(filepath.Dir(path)); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".publish-*")
	if err != nil {
		return fmt.Errorf("create temporary repository-state file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := writeSyncClose(temporary, data); err != nil {
		return err
	}
	if err := os.Link(temporaryPath, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return os.ErrExist
		}
		return fmt.Errorf("publish create-only repository-state file %q: %w", path, err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return nil
}

func (s fileStore) replace(path string, data []byte) error {
	if err := s.ensureDir(filepath.Dir(path)); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".replace-*")
	if err != nil {
		return fmt.Errorf("create temporary repository-state file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := writeSyncClose(temporary, data); err != nil {
		return err
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("atomically replace repository-state file %q: %w", path, err)
	}
	return syncDirectory(filepath.Dir(path))
}

func writeSyncClose(file *os.File, data []byte) error {
	if _, err := file.Write(data); err != nil {
		file.Close()
		return fmt.Errorf("write temporary repository-state file: %w", err)
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return fmt.Errorf("flush temporary repository-state file: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close temporary repository-state file: %w", err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open repository-state directory %q for flush: %w", path, err)
	}
	defer directory.Close()
	if err := directory.Sync(); err != nil {
		return fmt.Errorf("flush repository-state directory %q: %w", path, err)
	}
	return nil
}

func (s fileStore) remove(path string) error {
	if err := s.requireRegularFile(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove repository-state file %q: %w", path, err)
	}
	return syncDirectory(filepath.Dir(path))
}

func pathExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}
