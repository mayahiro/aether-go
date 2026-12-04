package derived

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"os"
	"slices"
	"sync"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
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
	mu         sync.Mutex
	collecting sync.Mutex
	pinned     storage.File
	fs         FS
	file       storage.File
	h          header
	entries    map[Key]extent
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
	if fs == nil {
		return nil
	}
	return openStore(fs, path, main, nil, false)
}
func OpenExisting(fs FS, path string, main storage.File) *Store {
	s, _ := existingStore(fs, path, main, false)
	return s
}
func existingStore(fs FS, path string, main storage.File, readOnly bool) (*Store, error) {
	if fs == nil {
		return nil, invalid
	}
	f, err := fs.OpenExistingOwned(path + ".derived")
	if err != nil {
		return nil, err
	}
	s := openStore(fs, path, main, f, readOnly)
	if s == nil {
		return nil, invalid
	}
	return s, nil
}
func openStore(fs FS, path string, main, f storage.File, readOnly bool) *Store {
	owner, err := fs.InspectOwned(main)
	if err != nil || len(owner.Name) > block-146 {
		if f != nil {
			f.Close()
		}
		return nil
	}
	s := &Store{fs: fs, entries: make(map[Key]extent)}
	if f == nil {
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
		if !readOnly && fs.RecoverCompact(f) != nil {
			break
		}
		s.h = h
		s.entries = entries
		if !readOnly && (owner.File != h.owner.File || owner.Parent != h.owner.Parent || owner.Name != h.owner.Name) {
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
		if s.file != s.pinned {
			s.file.Close()
		}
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
	var out []byte
	s.Load(k, func(raw []byte) bool { out = bytes.Clone(raw); return true })
	return out
}
func (s *Store) Load(k Key, fn func([]byte) bool) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	e, ok := s.entries[k]
	if !ok || !s.safe() {
		s.mu.Unlock()
		return false
	}
	m, err := s.file.MapReadOnly(int64(e.Offset + e.Length))
	s.mu.Unlock()
	if err != nil {
		return false
	}
	defer m.Close()
	raw := m.Bytes()[e.Offset : e.Offset+e.Length]
	return blake3.Sum256(raw) == e.Sum && fn(raw)
}
func (s *Store) Put(k, commit Key, raw []byte) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.safe() {
		return false
	}
	h := s.h
	off := h.tail
	end := off + uint64(len(raw))
	root := (end + 7) &^ 7
	if root > math.MaxInt64 || root < off {
		return false
	}
	if storage.WriteAt(s.file, raw, int64(off)) != nil {
		s.disable()
		return false
	}
	if root > end {
		if storage.WriteAt(s.file, make([]byte, root-end), int64(end)) != nil {
			s.disable()
			return false
		}
	}
	s.entries[k] = extent{off, uint64(len(raw)), blake3.Sum256(raw), commit}
	dir := directory(s.entries)
	if storage.WriteAt(s.file, dir, int64(root)) != nil {
		s.disable()
		return false
	}
	h.root = root
	h.length = uint64(len(dir))
	h.tail = root + h.length
	h.sum = blake3.Sum256(dir)
	if s.publish(h) != nil {
		s.disable()
		return false
	}
	return true
}
func directory(entries map[Key]extent) []byte {
	dir := make([]byte, 0, 112*len(entries))
	for _, key := range sortedKeys(entries) {
		v := entries[key]
		dir = append(dir, key[:]...)
		dir = append(dir, v.Commit[:]...)
		dir = le.AppendUint64(dir, v.Offset)
		dir = le.AppendUint64(dir, v.Length)
		dir = append(dir, v.Sum[:]...)
	}
	return dir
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
	s.FilterEntries(func(_ Key, c Key) bool { return live(c) })
}
func (s *Store) FilterEntries(keep func(Key, Key) bool) error {
	if s == nil {
		return nil
	}
	s.collecting.Lock()
	defer s.collecting.Unlock()
	s.mu.Lock()
	if !s.safe() {
		s.mu.Unlock()
		return invalid
	}
	src, base, entries := s.file, s.h, maps.Clone(s.entries)
	s.pinned = src
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.pinned = nil
		if s.file != src {
			src.Close()
		}
	}()
	before := len(entries)
	for k, e := range entries {
		if !keep(k, e.Commit) {
			delete(entries, k)
		}
	}
	if len(entries) == before {
		return nil
	}
	work, err := s.fs.BeginCompact(src)
	if err != nil {
		return err
	}
	defer work.Cleanup()
	candidate := work.Candidate()
	installed := false
	defer func() {
		if !installed {
			candidate.Close()
		}
	}()
	mapping, err := src.MapReadOnly(int64(base.tail))
	if err != nil {
		return err
	}
	defer mapping.Close()
	offset := uint64(start)
	for _, k := range sortedKeys(entries) {
		e := entries[k]
		raw := mapping.Bytes()[e.Offset : e.Offset+e.Length]
		if blake3.Sum256(raw) != e.Sum {
			delete(entries, k)
			continue
		}
		if err = storage.WriteAt(candidate, raw, int64(offset)); err != nil {
			return err
		}
		e.Offset = offset
		entries[k] = e
		offset = (offset + e.Length + 7) &^ 7
	}
	dir := directory(entries)
	h := header{generation: 1, root: offset, length: uint64(len(dir)), tail: offset + uint64(len(dir)), owner: base.owner, sum: blake3.Sum256(dir)}
	if err = candidate.Truncate(int64(h.tail)); err != nil {
		return err
	}
	if err = storage.WriteAt(candidate, dir, int64(h.root)); err != nil {
		return err
	}
	if err = storage.WriteAt(candidate, encode(h), block); err != nil {
		return err
	}
	h.generation++
	if err = storage.WriteAt(candidate, encode(h), 0); err != nil {
		return err
	}
	if err = candidate.Sync(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != src || s.h != base || !s.safe() {
		return errors.New("aether: derived generation changed")
	}
	if err = work.Replace(); err != nil {
		if errors.Is(err, storage.ErrCompactUnknown) {
			s.disable()
		}
		return err
	}
	s.file = candidate
	s.h = h
	s.entries = entries
	installed = true
	return nil
}

type remover interface{ RemoveDerived(storage.File) error }

func RemoveExisting(fs FS, path string, main storage.File) error {
	if _, ok := fs.(remover); !ok {
		return invalid
	}
	s, err := existingStore(fs, path, main, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			_, err = fs.InspectOwned(main)
		}
		return err
	}
	defer s.Close()
	return s.Remove(main)
}

func (s *Store) Remove(main storage.File) error {
	if s == nil {
		return invalid
	}
	s.collecting.Lock()
	defer s.collecting.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	fs, ok := s.fs.(remover)
	if !ok || s.file == nil {
		return invalid
	}
	id, err := s.fs.InspectOwned(s.file)
	if errors.Is(err, os.ErrNotExist) {
		_, err = s.fs.InspectOwned(main)
	} else if err == nil {
		if id.Links != 1 {
			return invalid
		}
		err = fs.RemoveDerived(s.file)
	}
	if err != nil {
		return err
	}
	s.disable()
	return nil
}

type observingFS struct{ storage.OSFS }

func (observingFS) OpenExistingOwned(path string) (storage.File, error) {
	return storage.OpenObservationFile(path)
}
func Inspect(path string, main storage.File) map[chunk.Hash32]chunk.Hash32 {
	s, _ := existingStore(observingFS{}, path, main, true)
	if s == nil {
		return nil
	}
	defer s.Close()
	return s.Entries()
}

func (s *Store) Entries() map[chunk.Hash32]chunk.Hash32 {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.safe() {
		return nil
	}
	out := make(map[chunk.Hash32]chunk.Hash32, len(s.entries))
	for k, e := range s.entries {
		out[chunk.Hash32(k)] = chunk.Hash32(e.Commit)
	}
	return out
}
