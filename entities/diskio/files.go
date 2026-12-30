//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package diskio

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func FileExists(file string) (bool, error) {
	_, err := os.Stat(file)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func DirExists(path string) (bool, error) {
	fi, err := os.Stat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return fi.IsDir(), nil
}

func IsDirEmpty(dir string) (bool, error) {
	f, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer f.Close()

	_, err = f.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		return true, nil
	}

	return false, err
}

func Fsync(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	return f.Sync()
}

// A crash keeps the rename only once the directory holding the new name is
// synced (and the old one too, where they differ).
func RenameAndSync(from, to string) error {
	return renameAndSync(from, to, Fsync)
}

func renameAndSync(from, to string, sync func(string) error) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	toDir := filepath.Dir(to)
	if err := sync(toDir); err != nil {
		return err
	}
	if fromDir := filepath.Dir(from); fromDir != toDir {
		return sync(fromDir)
	}
	return nil
}

// GetFileWithSizes gets all files in a directory including their filesize. Symlinks are not
// followed. Callers that only need the subdirectory names should use GetSubdirNames, which
// avoids a stat per entry.
func GetFileWithSizes(dirPath string) (map[string]int64, []string, error) {
	dir, err := os.Open(dirPath)
	if err != nil {
		return nil, nil, err
	}
	defer dir.Close()

	// Read all entries at once including file sizes
	fileInfos, err := dir.Readdir(-1)
	if err != nil {
		return nil, nil, err
	}

	fileSizes := make(map[string]int64)
	var dirs []string
	for _, info := range fileInfos {
		if !info.IsDir() { // Skip directories
			fileSizes[info.Name()] = info.Size()
		} else {
			dirs = append(dirs, info.Name())
		}
	}

	return fileSizes, dirs, nil
}

// GetSubdirNames returns the names of the subdirectories of dirPath. Entry types come from the
// directory read itself where the filesystem reports them, avoiding a stat per entry. Symlinks
// are not followed, so a symlink pointing at a directory is not returned.
func GetSubdirNames(dirPath string) ([]string, error) {
	dir, err := os.Open(dirPath)
	if err != nil {
		return nil, err
	}
	defer dir.Close()

	entries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, err
	}

	var dirs []string
	for _, entry := range entries {
		if entry.IsDir() {
			dirs = append(dirs, entry.Name())
		}
	}

	return dirs, nil
}

// GetDirSize calculates the total size of a directory recursively
func GetDirSize(dirPath string) (uint64, error) {
	var totalSize uint64
	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			totalSize += uint64(info.Size())
		}
		return nil
	})
	return totalSize, err
}

// IsPathElement reports whether name is one path element, so that joining it to
// a directory names an entry directly inside that directory.
func IsPathElement(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

// CheckPathElement returns an error naming kind and name where [IsPathElement] is false.
func CheckPathElement(kind, name string) error {
	if !IsPathElement(name) {
		return fmt.Errorf("invalid %s %q: not a single path element", kind, name)
	}
	return nil
}

// SanitizeFilePathJoin joins a root path and a relative file path, ensuring that the resulting path is within the root
// path. It assumes that the relativeFilePath is attacker controlled.
func SanitizeFilePathJoin(rootPath string, relativeFilePath string) (string, error) {
	// Resolve symlinks in root path
	rootPath, err := filepath.EvalSymlinks(rootPath)
	if err != nil {
		return "", fmt.Errorf("resolve symlinks for root path %q: %w", rootPath, err)
	}

	// clean the path to remove any ../ or ./ sequences
	cleanFilePath := filepath.Clean(relativeFilePath)
	if filepath.IsAbs(cleanFilePath) {
		return "", fmt.Errorf("relative file path %q is an absolute path", relativeFilePath)
	}
	combinedPath := filepath.Join(rootPath, cleanFilePath)
	finalPath := filepath.Clean(combinedPath)

	rel, err := filepath.Rel(rootPath, finalPath)
	if err != nil {
		return "", fmt.Errorf("make %q relative to %q: %w", finalPath, rootPath, err)
	}
	if strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("file path %q is outside shard root %q", finalPath, rootPath)
	}
	return finalPath, nil
}
