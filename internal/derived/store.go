package derived

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"slices"
	"sync"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/storage"
)

type FS = storage.DerivedFS
type Key [32]byte
type extent struct {
	Offset, Length uint64
	Sum            [32]byte
	Commit         Key
}
type header struct {
	generation, root, length, tail uint64
	owner                          storage.DerivedIdentity
	sum                            [32]byte
}

const block = 4096
const start = 2 * block

var le = binary.LittleEndian
var invalid = errors.New("aether: invalid derived cache")

type Store struct {
	mu      sync.Mutex
	fs      FS
	file    storage.File
	h       header
	entries map[Key]extent
}

func encode(h header) []byte {
	b := make([]byte, block)
	copy(b, "AETHERDV")
	le.PutUint32(b[8:], 1)
	for i, x := range [...]uint64{h.generation, h.root, h.length, h.tail, h.owner.File.Device, h.owner.File.Number, h.owner.Parent.Device, h.owner.Parent.Number} {
		le.PutUint64(b[16+8*i:], x)
	}
	copy(b[80:112], h.sum[:])
	le.PutUint16(b[112:], uint16(len(h.owner.Name)))
	copy(b[114:], h.owner.Name)
	sum := blake3.Sum256(b[:block-32])
	copy(b[block-32:], sum[:])
	return b
}
func decode(b []byte, size int64) (header, bool) {
	var h header
	if string(b[:8]) != "AETHERDV" || le.Uint32(b[8:]) != 1 || blake3.Sum256(b[:block-32]) != [32]byte(b[block-32:]) {
		return h, false
	}
	n := int(le.Uint16(b[112:]))
	if n == 0 || n > block-146 {
		return h, false
	}
	fields := []*uint64{&h.generation, &h.root, &h.length, &h.tail, &h.owner.File.Device, &h.owner.File.Number, &h.owner.Parent.Device, &h.owner.Parent.Number}
	for i, f := range fields {
		*f = le.Uint64(b[16+i*8:])
	}
	copy(h.sum[:], b[80:112])
	h.owner.Name = string(b[114 : 114+n])
	return h, h.generation > 0 && h.root >= start && h.root%8 == 0 && h.length%112 == 0 && h.root <= uint64(size) && h.length <= uint64(size)-h.root && h.tail == h.root+h.length
}
func Open(fs FS, path string, main storage.File) *Store {
	return openStore(fs, path, main, true)
}
func OpenExisting(fs FS, path string, main storage.File) *Store {
	return openStore(fs, path, main, false)
}
func openStore(fs FS, path string, main storage.File, create bool) *Store {
	if fs == nil {
		return nil
	}
	var f storage.File
	var err error
	if !create {
		f, err = fs.OpenExistingOwned(path + ".derived")
		if err != nil {
			return nil
		}
	}
	owner, err := fs.InspectOwned(main)
	if err != nil || len(owner.Name) > block-146 {
		if f != nil {
			f.Close()
		}
		return nil
	}
	s := &Store{fs: fs, entries: make(map[Key]extent)}
	if create {
		f, err = fs.CreateExclusive(path + ".derived")
		if err == nil {
			s.file = f
			s.h = header{root: start, tail: start, owner: owner, sum: blake3.Sum256(nil)}
			if !s.safe() || f.Truncate(start) != nil || s.publish(s.h) != nil || s.publish(s.h) != nil {
				f.Close()
				return nil
			}
			return s
		}
		if !errors.Is(err, os.ErrExist) {
			return nil
		}
		f, err = fs.OpenExistingOwned(path + ".derived")
		if err != nil {
			return nil
		}
	}
	s.file = f
	size, err := f.Size()
	if err != nil || !s.safe() {
		f.Close()
		return nil
	}
	var candidates []header
	for i := range 2 {
		var b [block]byte
		n, _ := f.ReadAt(b[:], int64(i*block))
		if n >= 12 && string(b[:8]) == "AETHERDV" && le.Uint32(b[8:]) > 1 {
			f.Close()
			return nil
		}
		if n != block {
			continue
		}
		if h, ok := decode(b[:], size); ok {
			candidates = append(candidates, h)
		}
	}
	slices.SortFunc(candidates, func(a, b header) int {
		if a.generation > b.generation {
			return -1
		}
		if a.generation < b.generation {
			return 1
		}
		return 0
	})
	for _, h := range candidates {
		if h.owner.File != owner.File && (h.owner.Parent != owner.Parent || h.owner.Name != owner.Name) {
			break
		}
		m, e := f.MapReadOnly(int64(h.tail))
		if e != nil {
			continue
		}
		raw := m.Bytes()[h.root:h.tail]
		ok := blake3.Sum256(raw) == h.sum
		entries := make(map[Key]extent)
		for len(raw) > 0 && ok {
			k := Key(raw)
			v := extent{le.Uint64(raw[64:]), le.Uint64(raw[72:]), [32]byte(raw[80:]), Key(raw[32:])}
			_, dup := entries[k]
			ok = !dup && v.Offset >= start && v.Offset%8 == 0 && v.Offset <= h.root && v.Length <= h.root-v.Offset
			entries[k] = v
			raw = raw[112:]
		}
		m.Close()
		if !ok {
			continue
		}
		if fs.RecoverCompact(f) != nil {
			break
		}
		s.h = h
		s.entries = entries
		if owner.File != h.owner.File || owner.Parent != h.owner.Parent || owner.Name != h.owner.Name {
			s.rebind(owner)
		}
		return s
	}
	f.Close()
	return nil
}
func (s *Store) safe() bool {
	if s.file == nil {
		return false
	}
	id, err := s.fs.InspectOwned(s.file)
	return err == nil && id.Links == 1
}
func (s *Store) publish(h header) error {
	if !s.safe() || s.h.generation == math.MaxUint64 {
		return invalid
	}
	h.generation = s.h.generation + 1
	if err := s.file.Sync(); err != nil {
		return err
	}
	if err := storage.WriteAt(s.file, encode(h), int64((h.generation%2)*block)); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.h = h
	return nil
}
func (s *Store) rebind(owner storage.DerivedIdentity) {
	h := s.h
	h.owner = owner
	if s.publish(h) != nil {
		s.disable()
	}
}
func (s *Store) Rebind(main storage.File) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		if id, e := s.fs.InspectOwned(main); e == nil {
			s.rebind(id)
		} else {
			s.disable()
		}
	}
}
func (s *Store) disable() {
	if s.file != nil {
		s.file.Close()
		s.file = nil
	}
}
func (s *Store) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disable()
}
func (s *Store) Get(k Key) []byte {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(k)
}
func (s *Store) read(k Key) []byte {
	var out []byte
	s.visit(k, func(raw []byte) bool { out = bytes.Clone(raw); return true })
	return out
}
func (s *Store) Load(k Key, fn func([]byte) bool) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.visit(k, fn)
}
func (s *Store) visit(k Key, fn func([]byte) bool) bool {
	e, ok := s.entries[k]
	if !ok || !s.safe() {
		return false
	}
	m, err := s.file.MapReadOnly(int64(e.Offset + e.Length))
	if err != nil {
		return false
	}
	defer m.Close()
	raw := m.Bytes()[e.Offset : e.Offset+e.Length]
	if blake3.Sum256(raw) != e.Sum {
		return false
	}
	return fn(raw)
}
func (s *Store) Put(k, commit Key, raw []byte) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.safe() {
		return
	}
	h := s.h
	off := h.tail
	end := off + uint64(len(raw))
	root := (end + 7) &^ 7
	if root > math.MaxInt64 || root < off {
		return
	}
	if storage.WriteAt(s.file, raw, int64(off)) != nil {
		s.disable()
		return
	}
	if root > end {
		if storage.WriteAt(s.file, make([]byte, root-end), int64(end)) != nil {
			s.disable()
			return
		}
	}
	s.entries[k] = extent{off, uint64(len(raw)), blake3.Sum256(raw), commit}
	dir := make([]byte, 0, 112*len(s.entries))
	for _, key := range sortedKeys(s.entries) {
		v := s.entries[key]
		dir = append(dir, key[:]...)
		dir = append(dir, v.Commit[:]...)
		dir = le.AppendUint64(dir, v.Offset)
		dir = le.AppendUint64(dir, v.Length)
		dir = append(dir, v.Sum[:]...)
	}
	if storage.WriteAt(s.file, dir, int64(root)) != nil {
		s.disable()
		return
	}
	h.root = root
	h.length = uint64(len(dir))
	h.tail = root + h.length
	h.sum = blake3.Sum256(dir)
	if s.publish(h) != nil {
		s.disable()
	}
}
func sortedKeys(entries map[Key]extent) []Key {
	keys := make([]Key, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b Key) int { return bytes.Compare(a[:], b[:]) })
	return keys
}

func (s *Store) Has(k Key) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.entries[k]
	return s.file != nil && ok
}

func (s *Store) Collect(live func(Key) bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.safe() {
		return
	}
	needed := false
	for _, e := range s.entries {
		if !live(e.Commit) {
			needed = true
			break
		}
	}
	if !needed {
		return
	}
	work, err := s.fs.BeginCompact(s.file)
	if err != nil {
		return
	}
	defer work.Cleanup()
	next := &Store{fs: s.fs, file: work.Candidate(), entries: map[Key]extent{}, h: header{root: start, tail: start, owner: s.h.owner, sum: blake3.Sum256(nil)}}
	defer func() {
		if next.file != nil {
			next.file.Close()
		}
	}()
	if next.file.Truncate(start) != nil || next.publish(next.h) != nil || next.publish(next.h) != nil {
		return
	}
	for _, k := range sortedKeys(s.entries) {
		e := s.entries[k]
		if !live(e.Commit) {
			continue
		}
		if raw := s.read(k); raw != nil {
			next.Put(k, e.Commit, raw)
			if next.file == nil {
				return
			}
		}
	}
	if err = work.Replace(); err != nil {
		if errors.Is(err, storage.ErrCompactUnknown) {
			s.disable()
		}
		return
	}
	s.disable()
	s.file = next.file
	next.file = nil
	s.h = next.h
	s.entries = next.entries
}
