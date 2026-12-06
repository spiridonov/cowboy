// Package objstore is the object storage abstraction. The prototype ships a
// filesystem, an in-memory and an S3 implementation (Amazon S3 or any
// S3-compatible store) behind the same interface. Semantics follow S3:
// whole-object atomic puts, ranged gets, and keys that are plain strings with
// "/" as a convention only.
package objstore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("objstore: not found")

// Bucket is a flat namespace of immutable objects.
type Bucket interface {
	// Put stores data under key, replacing any existing object. It is atomic: a
	// reader sees the old object or the new one, never a partial one.
	Put(ctx context.Context, key string, data []byte) error
	// Get returns the whole object.
	Get(ctx context.Context, key string) ([]byte, error)
	// GetRange returns length bytes starting at off. A range that runs past the
	// end is truncated, like S3.
	GetRange(ctx context.Context, key string, off, length int64) ([]byte, error)
	// Size returns the object size in bytes.
	Size(ctx context.Context, key string) (int64, error)
	// Delete removes an object. Deleting a missing key is not an error.
	Delete(ctx context.Context, key string) error
	// List returns the keys with the given prefix, sorted.
	List(ctx context.Context, prefix string) ([]string, error)
}

// MaxDeleteBatch is the most keys one DeleteMany takes, the limit of S3's multi-object delete.
const MaxDeleteBatch = 1000

// BatchDeleter is a Bucket that can delete many objects in one request, like S3's DeleteObjects. It is optional: a caller that
// wants batches asks a Bucket for it with a type assertion, and deletes one object at a time when the Bucket cannot. (A Bucket that
// wraps another one and does not implement it hides the wrapped one's, so the wrapper's own Delete is the one that runs.)
type BatchDeleter interface {
	// DeleteMany removes the objects with the given keys, at most MaxDeleteBatch of them. It returns one entry for each key, in the
	// order of the keys: nil for a key that is gone (a missing key is not an error), and the reason for one that could not be deleted;
	// the others are deleted all the same. A request that fails as a whole gives every key its error.
	DeleteMany(ctx context.Context, keys []string) []error
}

// errBatchTooBig is the answer of DeleteMany to every key of a request of more than MaxDeleteBatch keys.
func errBatchTooBig(n int) error {
	return fmt.Errorf("objstore: DeleteMany of %d keys, at most %d", n, MaxDeleteBatch)
}

// deleteMany is DeleteMany for a Bucket whose Delete is cheap: the limit, and then each key on its own.
func deleteMany(ctx context.Context, b Bucket, keys []string) []error {
	errs := make([]error, len(keys))
	if len(keys) > MaxDeleteBatch {
		err := errBatchTooBig(len(keys))
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	for i, k := range keys {
		errs[i] = b.Delete(ctx, k)
	}
	return errs
}

func validKey(key string) error {
	if key == "" || strings.HasPrefix(key, "/") || strings.Contains(key, "..") || strings.Contains(key, "\x00") {
		return fmt.Errorf("objstore: invalid key %q", key)
	}
	return nil
}

// ---- memory ----

// Memory is an in-memory Bucket, for tests and the all-in-one demo.
type Memory struct {
	mu   sync.RWMutex
	objs map[string][]byte
}

// NewMemory returns an empty in-memory bucket.
func NewMemory() *Memory { return &Memory{objs: map[string][]byte{}} }

func (m *Memory) Put(_ context.Context, key string, data []byte) error {
	if err := validKey(key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = append([]byte(nil), data...)
	return nil
}

func (m *Memory) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), d...), nil
}

func (m *Memory) GetRange(_ context.Context, key string, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("objstore: bad range %d+%d", off, length)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	if off >= int64(len(d)) {
		return []byte{}, nil
	}
	end := off + length
	if end > int64(len(d)) {
		end = int64(len(d))
	}
	return append([]byte(nil), d[off:end]...), nil
}

func (m *Memory) Size(_ context.Context, key string) (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.objs[key]
	if !ok {
		return 0, ErrNotFound
	}
	return int64(len(d)), nil
}

func (m *Memory) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objs, key)
	return nil
}

// DeleteMany removes the keys one after another; see BatchDeleter.
func (m *Memory) DeleteMany(ctx context.Context, keys []string) []error {
	return deleteMany(ctx, m, keys)
}

func (m *Memory) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []string
	for k := range m.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out, nil
}

// ---- filesystem ----

// FS is a Bucket backed by a directory.
type FS struct {
	root string
	// NoSync leaves out the fsync of an object before it is renamed into place. S3 does not make a client wait for a disk, so a dev cluster
	// whose directory stands for a bucket spends the IOPS of its volume on what a bucket would not charge it for; an object that was
	// not synced can be lost in a crash of the machine, which a bucket's objects cannot.
	NoSync bool
}

// NewFS returns a bucket rooted at dir, creating it if needed.
func NewFS(dir string) (*FS, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	return &FS{root: abs}, nil
}

func (f *FS) path(key string) (string, error) {
	if err := validKey(key); err != nil {
		return "", err
	}
	return filepath.Join(f.root, filepath.FromSlash(key)), nil
}

func (f *FS) Put(_ context.Context, key string, data []byte) error {
	p, err := f.path(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".put-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	cleanup := func() { _ = os.Remove(name) }
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if !f.NoSync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			cleanup()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(name, p); err != nil {
		cleanup()
		return err
	}
	return nil
}

func (f *FS) Get(_ context.Context, key string) ([]byte, error) {
	p, err := f.path(key)
	if err != nil {
		return nil, err
	}
	d, err := os.ReadFile(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	return d, err
}

func (f *FS) GetRange(_ context.Context, key string, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("objstore: bad range %d+%d", off, length)
	}
	p, err := f.path(key)
	if err != nil {
		return nil, err
	}
	fh, err := os.Open(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return nil, err
	}
	if off >= st.Size() {
		return []byte{}, nil
	}
	if off+length > st.Size() {
		length = st.Size() - off
	}
	buf := make([]byte, length)
	if _, err := fh.ReadAt(buf, off); err != nil {
		return nil, err
	}
	return buf, nil
}

func (f *FS) Size(_ context.Context, key string) (int64, error) {
	p, err := f.path(key)
	if err != nil {
		return 0, err
	}
	st, err := os.Stat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (f *FS) Delete(_ context.Context, key string) error {
	p, err := f.path(key)
	if err != nil {
		return err
	}
	err = os.Remove(p)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// DeleteMany removes the keys one after another; see BatchDeleter.
func (f *FS) DeleteMany(ctx context.Context, keys []string) []error { return deleteMany(ctx, f, keys) }

func (f *FS) List(_ context.Context, prefix string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(f.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".put-") {
			return nil
		}
		rel, err := filepath.Rel(f.root, p)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}
