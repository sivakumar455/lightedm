package store

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ServerLock uses an exclusive file lock (flock) to prevent multiple lightedm
// server instances from owning the same SQLite database simultaneously.
type ServerLock struct {
	file *os.File
	path string
}

// TryAcquireServerLock attempts a non-blocking exclusive lock on <dbPath>.lock.
// Returns (lock, true) on success, or (nil, false) if another process holds it.
func TryAcquireServerLock(dbPath string) (*ServerLock, bool) {
	lockPath := dbPath + ".lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0755); err != nil {
		return nil, false
	}

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, false
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, false
	}

	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	_ = f.Sync()

	return &ServerLock{file: f, path: lockPath}, true
}

// Path returns the path of the lock file.
func (l *ServerLock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Release closes the lock file and releases the flock.
func (l *ServerLock) Release() {
	if l == nil || l.file == nil {
		return
	}
	_ = l.file.Close()
}

// withInitLock acquires a blocking exclusive flock on <dbPath>.init.lock for the
// duration of fn so concurrent processes opening a new SQLite file don't race
// on PRAGMA journal_mode = WAL or initial schema creation.
func withInitLock(dbPath string, fn func() error) error {
	if dbPath == "" || dbPath == ":memory:" || len(dbPath) >= 5 && dbPath[:5] == "file:" {
		return fn()
	}
	lockPath := dbPath + ".init.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0755); err != nil {
		return fn()
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return fn()
	}
	defer func() { _ = f.Close() }()

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return fn()
	}
	return fn()
}
