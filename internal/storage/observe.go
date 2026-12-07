package storage

import (
	"context"
	"encoding/binary"
	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"os"
)

func OpenObservationFile(path string) (File, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() {
		f.Close()
		if e != nil {
			return nil, e
		}
		return nil, os.ErrInvalid
	}
	paths, err := databasePaths(path)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &osFile{File: f, info: st, path: path, sourcePaths: paths}, nil
}

type Observation struct {
	*Store
	File  File
	Names map[string]Hash
	Size  int64
	Slots [2]*Super
}

func Observe(ctx context.Context, path string) (*Observation, error) {
	return ObserveIndexed(ctx, path, RecoveryOptions{})
}

func ObserveIndexed(ctx context.Context, path string, opts RecoveryOptions) (*Observation, error) {
	f, e := OpenObservationFile(path)
	if e != nil {
		return nil, e
	}
	s, n, e := readGeneration(ctx, f, nil, false, false, opts)
	if e != nil {
		f.Close()
		return nil, e
	}
	o := &Observation{Store: s, Names: n, File: f}
	o.Size, e = f.Size()
	if e != nil {
		o.Close()
		return nil, e
	}
	b := s.region.Bytes()
	for i := range o.Slots {
		off := i * BlockSize
		if v, ok := parseSuper(b[off:off+BlockSize], int64(off), o.Size); ok {
			o.Slots[i] = &v
		}
	}
	if len(n) == 0 {
		n["main"] = Hash{}
	}
	return o, nil
}
func (o *Observation) Close() { o.Store.Release(); o.File.Close() }

type PhysicalStats struct {
	Count uint64 `json:"count"`
	Bytes uint64 `json:"bytes"`
}

func (o *Observation) Physical() (map[byte]PhysicalStats, uint64, error) {
	live := map[Hash]bool{}
	stack := append(o.Meta.Heads(), o.Refs, o.MetaRoot)
	for _, h := range o.Names {
		stack = append(stack, h)
	}
	for len(stack) > 0 {
		h := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if live[h] || h == (Hash{}) {
			continue
		}
		v, e := o.Lookup(h)
		if e != nil {
			return nil, 0, e
		}
		live[h] = true
		for edge, target := range v.Edges(h) {
			if !o.Meta.Skip(edge, target) {
				stack = append(stack, target)
			}
		}
	}
	stats := map[byte]PhysicalStats{}
	var dead uint64
	b := o.region.Bytes()
	for off := uint64(DataStart); off < o.Tail; {
		n := 16 + uint64(binary.LittleEndian.Uint32(b[off+8:]))
		v := chunk.View(b[off : off+n])
		size := (n + 7) &^ 7
		kind := byte(v.Kind())
		s := stats[kind]
		s.Count++
		s.Bytes += size
		stats[kind] = s
		h := Hash(blake3.Sum256(v))
		if !live[h] {
			dead += size
		} else {
			delete(live, h)
		}
		off += size
	}
	return stats, dead, nil
}
