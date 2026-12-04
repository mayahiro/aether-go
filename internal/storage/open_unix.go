//go:build unix && !android && !ios && !aix && !solaris && !hurd

package storage

import "os"

func openFile(path string) (*os.File, error) { return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600) }
func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func openExistingFile(path string) (*os.File, error) { return os.OpenFile(path, os.O_RDWR, 0) }

func createCandidate(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
}
func replaceFile(from, to string) error { return os.Rename(from, to) }
