// Package dst provides deterministic, crashable storage for durability tests.
package dst

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/mayahiro/aether-go/internal/storage"
)

var ErrInjectedCrash = errors.New("simulated process stopped")

type Mode int

const (
	Drop Mode = iota
	Torn
	Reordered
	Full
)

type op struct {
	offset   int
	data     []byte
	truncate bool
}

type inode struct {
	symlink    string
	id         uint64
	data, disk []byte
	pending    []op
	owner      *file
	named      bool
	record     *workRecord
	workDir    string
}

type FS struct {
	directories          map[string]uint64
	mu                   sync.Mutex
	files                map[string]*inode
	stable               map[string]*inode
	epoch, serial        uint64
	rng                  *rand.Rand
	Hook                 func(string) error
	Writes, Maps, Unmaps int
	Trace                []string
}

func New(seed int64) *FS {
	return &FS{files: make(map[string]*inode), stable: make(map[string]*inode), rng: rand.New(rand.NewSource(seed))}
}

type Clock struct{ Time int64 }

func (c *Clock) NowUnixNano() int64 { return c.Time }

type file struct {
	fs        *FS
	node      *inode
	name      string
	candidate bool
}

func (f *FS) OpenOwned(name string) (storage.File, error) {
	return f.openOwned(name, true)
}

func (f *FS) OpenExistingDatabase(name string) (storage.File, error) { return f.openOwned(name, false) }

func (f *FS) openOwned(name string, create bool) (storage.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.files[name]
	for hops := 0; n != nil && n.symlink != ""; hops++ {
		if hops >= 40 {
			return nil, errors.New("symbolic link cycle")
		}
		name = n.symlink
		n = f.files[name]
	}
	if n == nil {
		if !create {
			return nil, os.ErrNotExist
		}
		n = &inode{}
		f.files[name] = n
	}
	if n.owner != nil {
		return nil, storage.ErrAlreadyOpen
	}
	h := &file{fs: f, node: n, name: name}
	n.owner = h
	return h, nil
}

func (f *file) fire(point string) error {
	if h := f.fs.Hook; h != nil {
		if strings.HasSuffix(f.name, ".derived") {
			point = "derived-" + point
		}
		if f.candidate {
			point = "compact-file-" + point
		}
		err := h(point)
		if errors.Is(err, ErrInjectedCrash) {
			panic(ErrInjectedCrash)
		}
		return err
	}
	return nil
}

func (f *file) Checkpoint(point string) {
	if err := f.fire(point); err != nil {
		panic(err)
	}
}

func (f *file) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.node.owner == f {
		f.node.owner = nil
	}
	return nil
}

func resize(p []byte, n int) []byte {
	if len(p) >= n {
		return p[:n]
	}
	return append(p, make([]byte, n-len(p))...)
}

func write(data []byte, p []byte, off int) []byte {
	if off+len(p) > len(data) {
		data = resize(data, off+len(p))
	}
	copy(data[off:], p)
	return data
}

func (f *file) Truncate(n int64) error {
	if err := f.fire("before-truncate"); err != nil {
		return err
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.node.data = resize(f.node.data, int(n))
	f.node.pending = append(f.node.pending, op{offset: int(n), truncate: true})
	return nil
}

func (f *file) part(p []byte, off int) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	f.node.data = write(f.node.data, p, off)
	f.node.pending = append(f.node.pending, op{offset: off, data: bytes.Clone(p)})
}

func (f *file) WriteAt(p []byte, off int64) (int, error) {
	tag := "log"
	if off < storage.DataStart {
		tag = "super"
	}
	if err := f.fire("before-" + tag); err != nil {
		return 0, err
	}
	f.fs.mu.Lock()
	f.fs.Writes++
	f.fs.mu.Unlock()
	n := len(p) / 2
	if tag == "super" && n > 80 {
		n = 80
	}
	f.part(p[:n], int(off))
	if err := f.fire("mid-" + tag); err != nil {
		return n, err
	}
	f.part(p[n:], int(off)+n)
	return len(p), f.fire("after-" + tag)
}

func (f *file) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if off < 0 || off > int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *file) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return int64(len(f.node.data)), nil
}

func (f *file) Sync() error {
	if err := f.fire("before-sync"); err != nil {
		return err
	}
	f.fs.mu.Lock()
	n := f.node
	n.disk = bytes.Clone(n.data)
	n.pending = nil
	named := n.named
	f.fs.mu.Unlock()
	if !named {
		if err := f.fire("before-directory-sync"); err != nil {
			return err
		}
		f.fs.mu.Lock()
		n.named = true
		f.fs.stable[f.name] = n
		f.fs.mu.Unlock()
	}
	return f.fire("after-sync")
}

type mapping struct {
	data []byte
	fs   *FS
}

func (m *mapping) Bytes() []byte { return m.data }
func (m *mapping) Close() error {
	m.fs.mu.Lock()
	defer m.fs.mu.Unlock()
	m.fs.Unmaps++
	return nil
}

func (f *file) MapReadOnly(n int64) (storage.Mapping, error) {
	if err := f.fire("before-map"); err != nil {
		return nil, err
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if n < 0 || n > int64(len(f.node.data)) {
		return nil, io.ErrUnexpectedEOF
	}
	f.fs.Maps++
	return &mapping{bytes.Clone(f.node.data[:n]), f.fs}, nil
}

func (f *FS) Crash(mode Mode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Trace = nil
	f.epoch++
	names := maps.Clone(f.stable)
	maps.Copy(names, f.files)
	visited := map[*inode]bool{}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		n := f.files[name]
		if stable := f.stable[name]; n != stable {
			if mode == Drop || (mode != Full && f.rng.Intn(2) == 0) {
				n = stable
			}
			f.Trace = append(f.Trace, fmt.Sprintf("name=%s visible=%t", name, n != nil))
		}
		if n == nil {
			delete(f.files, name)
			continue
		}
		f.files[name] = n
		if visited[n] {
			continue
		}
		visited[n] = true
		n.owner = nil
		n.named = true
		switch mode {
		case Full:
			n.disk = bytes.Clone(n.data)
		case Torn, Reordered:
			pages := make(map[int]bool)
			for _, p := range n.pending {
				if p.truncate {
					if f.rng.Intn(2) == 0 {
						n.disk = resize(n.disk, p.offset)
						f.Trace = append(f.Trace, fmt.Sprintf("length=%d", p.offset))
					}
					continue
				}
				if mode == Torn {
					count := f.rng.Intn(len(p.data) + 1)
					if count > 0 {
						n.disk = write(n.disk, p.data[:count], p.offset)
						f.Trace = append(f.Trace, fmt.Sprintf("%d+%d", p.offset, count))
					}
					continue
				}
				for j := 0; j < len(p.data); {
					off := p.offset + j
					page := off / 4096
					keep, ok := pages[page]
					if !ok {
						keep = f.rng.Intn(2) == 0
						pages[page] = keep
					}
					end := min(len(p.data), j+4096-off%4096)
					if keep {
						n.disk = write(n.disk, p.data[j:end], off)
						f.Trace = append(f.Trace, fmt.Sprintf("page=%d", page))
					}
					j = end
				}
			}
		}
		n.data = bytes.Clone(n.disk)
		n.pending = nil
	}
	for name, n := range f.files {
		if n.workDir != "" && strings.TrimSuffix(name, "/candidate") == n.workDir && f.files[n.workDir] == nil {
			delete(f.files, name)
		}
	}
	f.stable = maps.Clone(f.files)
}

func (f *FS) Image(name string) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.Clone(f.files[name].disk)
}

func (f *FS) Restore(name string, p []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[name] = &inode{data: bytes.Clone(p), disk: bytes.Clone(p), named: true}
	f.stable[name] = f.files[name]
}
