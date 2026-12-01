package aether

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/storage"
)

type basicFS struct{ FS }

func TestCompactValidation(t *testing.T) {
	fs := dst.New(3)
	for _, tc := range []struct {
		policy RetentionPolicy
		err    error
	}{
		{RetentionPolicy{KeepLastCommits: -1}, ErrInvalidRetentionPolicy}, {RetentionPolicy{KeepDuration: -1}, ErrInvalidRetentionPolicy},
		{RetentionPolicy{KeepAllHistory: true, KeepLastCommits: 1}, ErrInvalidRetentionPolicy}, {RetentionPolicy{KeepDuration: 1}, ErrRetentionUnsupported}, {RetentionPolicy{KeepLastCommits: 1}, ErrRetentionUnsupported},
	} {
		_, err := Open("untouched", &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: true, Policy: tc.policy}})
		wantErr(t, err, tc.err)
		db, err := Open("manual", &Options{FS: fs})
		requireOK(t, err)
		writes := fs.Writes
		_, err = db.Compact(t.Context(), tc.policy)
		wantErr(t, err, tc.err)
		if fs.Writes != writes {
			t.Fatal("retention wrote data")
		}
		requireOK(t, db.Close())
	}
	for _, o := range []AutoCompactOptions{{MinFileSize: -1}, {Cooldown: -1}, {GrowthFactor: math.NaN()}, {GrowthFactor: math.Inf(1)}, {GrowthFactor: 1}, {GrowthFactor: -1}} {
		o.Enabled = true
		_, err := Open("untouched", &Options{FS: fs, AutoCompact: o})
		wantErr(t, err, ErrInvalidAutoCompactOptions)
	}
	_, err := Open("untouched", &Options{FS: basicFS{fs}, AutoCompact: AutoCompactOptions{Enabled: true}})
	wantErr(t, err, ErrCompactUnsupported)
	if !slices.Equal(fs.Names(), []string{"manual"}) {
		t.Fatal(fs.Names())
	}
	db, err := Open("legacy", &Options{FS: basicFS{fs}})
	requireOK(t, err)
	mustPut(t, db, "main", "v", nil)
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	wantErr(t, err, ErrCompactUnsupported)
	if db.job != nil {
		t.Fatal("disabled job")
	}
	requireOK(t, db.Close())
}

func TestOnlineFileReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	alias := filepath.Join(dir, "alias")
	db, err := Open(path, nil)
	requireOK(t, err)
	base := mustPut(t, db, "main", "key", []byte("retained"))
	requireOK(t, db.Close())
	requireOK(t, os.Symlink(path, alias))
	db, err = Open(alias, nil)
	requireOK(t, err)
	defer db.Close()
	before, err := db.Compact(t.Context(), RetentionPolicy{KeepAllHistory: true})
	requireOK(t, err)
	S := before.AfterBytes
	foreign, err := Open(path+".compact", nil)
	requireOK(t, err)
	mustPut(t, foreign, "main", "owner", []byte("foreign"))
	requireOK(t, foreign.Close())
	neighbor, err := os.ReadFile(path + ".compact")
	requireOK(t, err)
	requireOK(t, db.Branch("garbage", "main"))
	var removed Hash32
	for i := range 6 {
		removed = mustPut(t, db, "garbage", fmt.Sprint(i), bytes.Repeat([]byte{byte(i)}, 8192))
	}
	snap, err := db.SnapshotAt(removed)
	requireOK(t, err)
	old := db.current.Load().owner.file
	oldStat, err := os.Stat(path)
	requireOK(t, err)
	start, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		i := 0
		for row, err := range db.DiffBranches("main", "garbage") {
			if err != nil {
				done <- err
				return
			}
			if i == 0 {
				close(start)
				<-resume
			}
			if row.Op != DiffAdd || !row.NewIsBlob || string(row.Key) != fmt.Sprint(i) {
				done <- errors.New("diff lost old file")
				return
			}
			i++
		}
		if i != 6 {
			done <- fmt.Errorf("diff count %d", i)
			return
		}
		done <- nil
	}()
	await(t, start)
	requireOK(t, db.DeleteBranch("garbage"))
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if stats.BeforeBytes <= 3*S || 2*stats.AfterBytes > 3*S || stats.ReclaimedBytes != stats.BeforeBytes-stats.AfterBytes || stats.LiveChunks != 3 || stats.Duration <= 0 {
		t.Fatal(S, stats)
	}
	t.Logf("baseline=%d before=%d after=%d reclaimed=%d reachable=%d", S, stats.BeforeBytes, stats.AfterBytes, stats.ReclaimedBytes, stats.LiveChunks)
	nextStat, err := os.Stat(alias)
	requireOK(t, err)
	if os.SameFile(oldStat, nextStat) {
		t.Fatal("original inode retained at path")
	}
	if _, err = os.Readlink(alias); err != nil {
		t.Fatal("symlink replaced", err)
	}
	_, err = db.SnapshotAt(removed)
	wantErr(t, err, ErrCommitNotFound)
	for _, name := range []string{path, alias} {
		_, err = Open(name, nil)
		wantErr(t, err, ErrAlreadyOpen)
	}
	for i := range 6 {
		v, ok, err := snap.Get([]byte(fmt.Sprint(i)))
		if !ok || err != nil || !bytes.Equal(v, bytes.Repeat([]byte{byte(i)}, 8192)) {
			t.Fatal("old snapshot", i, err)
		}
	}
	requireOK(t, snap.Close())
	_, err = old.Size()
	requireOK(t, err)
	close(resume)
	requireOK(t, await(t, done))
	if _, err = old.Size(); err == nil {
		t.Fatal("old file still open")
	}
	requireOK(t, db.Close())
	db, err = Open(path, nil)
	requireOK(t, err)
	defer db.Close()
	h, err := db.Head("main")
	if err != nil || h != base {
		t.Fatal(h, err)
	}
	data, err := os.ReadFile(path + ".compact")
	if err != nil || !bytes.Equal(neighbor, data) {
		t.Fatal("foreign database changed", err)
	}
}

func TestHardLinkRecheckAndViewUpdate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	db, err := Open(path, nil)
	requireOK(t, err)
	defer db.Close()
	base := mustPut(t, db, "main", "v", []byte("old"))
	link := path + ".link"
	requireOK(t, os.Link(path, link))
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	wantErr(t, err, ErrMultipleHardLinks)
	requireOK(t, os.Remove(link))
	db.checkpoint = func(p string) {
		if p == "compact-verified" {
			requireOK(t, os.Link(path, link))
		}
	}
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	wantErr(t, err, ErrMultipleHardLinks)
	requireOK(t, os.Remove(link))
	db.checkpoint = nil
	start, finish := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.View("main", func(s Snapshot) error {
			close(start)
			<-finish
			_, err := db.Update("main", func(tx WriteTx) error { return tx.Put([]byte("v"), []byte("new")) })
			if err != nil {
				return err
			}
			v, ok, err := s.Get([]byte("v"))
			if err != nil || !ok || string(v) != "old" || s.CommitHash() != base {
				return errors.New("view changed across swap")
			}
			return nil
		})
	}()
	await(t, start)
	_, err = db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	close(finish)
	requireOK(t, await(t, done))
}

func TestCompactSlotsAndSharedRefs(t *testing.T) {
	o := oracle{}
	blob := bytes.Repeat([]byte{3}, 3000)
	data := o.tree([]Entry{{[]byte("v"), blob}})
	a := modelCommit(o, data, 0)
	names := map[string][]byte{"main": a[:]}
	for i := range 512 {
		names[fmt.Sprintf("alias-%03d", i)] = a[:]
	}
	initial := oracle{}
	shared := initial.tree(orderedRows(names))
	for chunk.View(initial[shared]).Level() != 0 {
		shared = chunk.View(initial[shared]).Item(0).Hash
	}
	leaf := chunk.View(initial[shared])
	if string(leaf.Key(leaf.Len()-1)) == "main" {
		t.Fatal("fixture needs a separate first leaf")
	}
	b := modelCommit(o, shared, 1, a)
	names["main"] = b[:]
	refs := o.tree(orderedRows(names))
	if !bytes.Equal(o[shared], leaf) {
		t.Fatal("refs and data must share the canonical leaf")
	}
	var log []byte
	for _, raw := range o {
		log = append(log, refLog(raw)...)
	}
	image := append(refSuper(7, refs, uint64(8192+len(log))), make([]byte, 4096)...)
	fs := dst.New(7)
	fs.Restore("data", append(image, log...))
	opts := &Options{FS: fs}
	db, err := Open("data", opts)
	requireOK(t, err)
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if stats.LiveChunks != uint64(len(o)) {
		t.Fatal("double-counted shared node", stats)
	}
	requireOK(t, db.Close())
	raw := fs.Image("data")
	for i := range 2 {
		p := bytes.Clone(raw)
		p[i*4096] ^= 0xff
		fs.Restore("copy", p)
		db, err = Open("copy", opts)
		requireOK(t, err)
		g := db.current.Load().store
		if g.Generation != uint64(8-i) || g.Refs != refs || g.Tail != uint64(len(p)) {
			t.Fatal("surviving slot", i, g.Super)
		}
		checkView(t, db, "main", leaf.Len(), func(i int) Entry { val, _ := leaf.Value(i); return Entry{leaf.Key(i), val} })
		checkView(t, db, "alias-000", 1, func(int) Entry { return Entry{[]byte("v"), blob} })
		requireOK(t, db.Close())
	}
}

func TestCompactWaitingAndClose(t *testing.T) {
	for _, automatic := range []bool{false, true} {
		fs := dst.New(5)
		start, resume := make(chan struct{}), make(chan struct{})
		notify := make(chan error, 2)
		opts := &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: automatic, MinFileSize: 1, GrowthFactor: 1.0001, OnComplete: func(_ CompactStats, e error) { notify <- e }}}
		db, err := Open("data", opts)
		requireOK(t, err)
		var once sync.Once
		fs.Hook = func(p string) error {
			if p == "compact-mark" {
				once.Do(func() { close(start); <-resume })
			}
			return nil
		}
		if automatic {
			mustPut(t, db, "main", "v", nil)
		} else {
			go func() { _, err := db.Compact(context.Background(), RetentionPolicy{}); notify <- err }()
		}
		await(t, start)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { _, err := db.Compact(ctx, RetentionPolicy{}); done <- err }()
		cancel()
		wantErr(t, await(t, done), context.Canceled)
		go func() { _, err := db.Compact(context.Background(), RetentionPolicy{}); done <- err }()
		closed := make(chan error, 1)
		go func() { closed <- db.Close() }()
		await(t, db.life.Done())
		wantErr(t, await(t, done), ErrClosed)
		select {
		case <-closed:
			t.Fatal("Close returned with job active")
		default:
		}
		close(resume)
		requireOK(t, await(t, closed))
		if e := await(t, notify); !errors.Is(e, ErrClosed) && !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
		if !slices.Equal(fs.Names(), []string{"data"}) || fs.Maps != fs.Unmaps {
			t.Fatal(fs.Names(), fs.Maps, fs.Unmaps)
		}
	}
}

func TestAutoCompactTriggers(t *testing.T) {
	fs := dst.New(11)
	clock := &dst.Clock{Time: math.MinInt64}
	type outcome struct {
		stats CompactStats
		err   error
	}
	callback := make(chan outcome, 8)
	o := AutoCompactOptions{Enabled: true, MinFileSize: 15000, GrowthFactor: 2, Cooldown: 10, OnComplete: func(s CompactStats, e error) { callback <- outcome{s, e} }}
	opts := &Options{FS: fs, Clock: clock, AutoCompact: o}
	db, err := Open("data", opts)
	requireOK(t, err)
	defer db.Close()
	silent := func() {
		t.Helper()
		db.jobMu.Lock()
		defer db.jobMu.Unlock()
		if db.job != nil || len(callback) != 0 {
			t.Fatal("unexpected auto job")
		}
	}
	mustPut(t, db, "main", "small", nil)
	silent()
	fs.Hook = func(p string) error {
		if p == "compact-file-before-sync" {
			return errors.New("sync failed")
		}
		return nil
	}
	mustPut(t, db, "main", "big", bytes.Repeat([]byte{1}, 9000))
	r := await(t, callback)
	if r.err == nil || r.stats.AfterBytes != 0 || db.hasCompacted {
		t.Fatal("failed job", r)
	}
	fs.Hook = nil
	requireOK(t, db.Branch("b", "main"))
	r = await(t, callback)
	requireOK(t, r.err)
	if db.baseline != uint64(r.stats.AfterBytes) || !db.hasCompacted {
		t.Fatal("baseline not installed")
	}
	clock.Time = math.MinInt64 + 5
	mustPut(t, db, "main", "more", bytes.Repeat([]byte{2}, 30000))
	silent()
	clock.Time = math.MaxInt64
	requireOK(t, db.DeleteBranch("b"))
	requireOK(t, await(t, callback).err)
	clock.Time = 0
	mustPut(t, db, "main", "back", bytes.Repeat([]byte{3}, 100000))
	silent()
	clock.Time = 1
	var failed atomic.Bool
	fs.Hook = func(p string) error {
		if p == "work-before-cleanup" && failed.CompareAndSwap(false, true) {
			return errors.New("cleanup failed")
		}
		return nil
	}
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	if err == nil || stats.AfterBytes == 0 || db.baseline != uint64(stats.AfterBytes) || db.lastCompact != 1 {
		t.Fatal("confirmed cleanup failure", stats, err)
	}
	requireOK(t, db.Close())
	fs.Hook = nil
	db, err = Open("data", opts)
	requireOK(t, err)
	defer db.Close()
	if db.hasCompacted || db.baseline != db.current.Load().store.Tail || len(fs.Names()) != 1 {
		t.Fatal("reopen baseline or cleanup")
	}
	db.auto.MinFileSize = math.MaxInt64
	db.baseline = 1
	if db.due() {
		t.Fatal("minimum size ignored")
	}
	db.auto.MinFileSize = 1
	db.baseline = db.current.Load().store.Tail
	if db.due() {
		t.Fatal("growth ignored")
	}
}

func TestAutoCallbackClosesDB(t *testing.T) {
	fs := dst.New(13)
	start, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	var db *DB
	var err error
	opts := &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: true, MinFileSize: 1, GrowthFactor: 1.001, OnComplete: func(_ CompactStats, e error) {
		if e == nil {
			e = db.Close()
		}
		done <- e
	}}}
	db, err = Open("data", opts)
	requireOK(t, err)
	var once sync.Once
	fs.Hook = func(p string) error {
		if p == "compact-mark" {
			once.Do(func() { close(start); <-resume })
		}
		return nil
	}
	mustPut(t, db, "main", "kick", nil)
	await(t, start)
	for i := range 8 {
		requireOK(t, db.Branch(fmt.Sprintf("alias-%d", i), "main"))
	}
	close(resume)
	requireOK(t, await(t, done))
	if len(done) != 0 || len(fs.Names()) != 1 {
		t.Fatal("duplicate job or leaked candidate")
	}
	_, err = db.Head("main")
	wantErr(t, err, ErrClosed)
}

func TestCancelAfterReplacementStarts(t *testing.T) {
	fs := dst.New(6)
	db := openTest(t, fs)
	mustPut(t, db, "main", "v", nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fs.Hook = func(p string) error {
		if p == "replace-after-rename" {
			cancel()
		}
		return nil
	}
	stats, err := db.Compact(ctx, RetentionPolicy{})
	requireOK(t, err)
	if stats.AfterBytes < storage.DataStart {
		t.Fatal(stats)
	}
}

func TestCompactCatchupAndWriterCancellation(t *testing.T) {
	fs := dst.New(91)
	db := openTest(t, fs)
	mustPut(t, db, "main", "stable", blobValue)
	requireOK(t, db.Branch("delete-me", "main"))
	dead := mustPut(t, db, "delete-me", "unique", bytes.Repeat([]byte{7}, 3100))
	prev, err := db.SnapshotAt(dead)
	requireOK(t, err)
	defer prev.Close()
	var enter time.Time
	var held time.Duration
	tries, writes := 0, 0
	firstTail := db.current.Load().store.Tail
	db.checkpoint = func(point string) {
		switch point {
		case "compact-verified":
			if writes < 8 {
				if writes == 0 {
					requireOK(t, db.DeleteBranch("delete-me"))
				}
				mustPut(t, db, "main", fmt.Sprint(writes), []byte{byte(writes)})
				writes++
			}
		case "compact-writer-enter":
			enter = time.Now()
		case "compact-writer-leave":
			held += time.Since(enter)
		case "compact-catchup":
			tries++
		}
	}
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	if tries != 8 || writes != 8 || held <= 0 {
		t.Fatal(tries, writes, held)
	}
	t.Logf("retries=%d original tail growth=%d candidate bytes=%d writer intervals=%d total held=%s", tries, stats.BeforeBytes-int64(firstTail), stats.AfterBytes, tries+1, held)
	_, err = db.SnapshotAt(dead)
	wantErr(t, err, ErrCommitNotFound)
	checkView(t, db, "main", 9, func(i int) Entry {
		if i == 8 {
			return Entry{[]byte("stable"), blobValue}
		}
		return Entry{[]byte(fmt.Sprint(i)), []byte{byte(i)}}
	})
	verified, resume := make(chan struct{}), make(chan struct{})
	db.checkpoint = func(p string) {
		if p == "compact-verified" {
			close(verified)
			<-resume
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := db.Compact(ctx, RetentionPolicy{}); result <- err }()
	await(t, verified)
	entered, release := make(chan struct{}), make(chan struct{})
	writer := make(chan error, 1)
	go func() {
		_, err := db.Update("main", func(WriteTx) error { close(entered); <-release; return nil })
		writer <- err
	}()
	await(t, entered)
	close(resume)
	cancel()
	wantErr(t, await(t, result), context.Canceled)
	close(release)
	requireOK(t, await(t, writer))
}

func TestQueuedManualCompactions(t *testing.T) {
	fs := dst.New(92)
	db := openTest(t, fs)
	mustPut(t, db, "main", "x", nil)
	var once sync.Once
	marked, release := make(chan struct{}), make(chan struct{})
	fs.Hook = func(p string) error {
		if p == "compact-mark" {
			once.Do(func() { close(marked); <-release })
		}
		return nil
	}
	start := db.current.Load().store.Generation
	results := make(chan error, 2)
	run := func() { _, err := db.Compact(t.Context(), RetentionPolicy{}); results <- err }
	go run()
	await(t, marked)
	go run()
	close(release)
	requireOK(t, await(t, results))
	requireOK(t, await(t, results))
	if db.current.Load().store.Generation != start+2 || len(fs.Names()) != 1 {
		t.Fatal("serialized replacements", fs.Names())
	}
}

func TestCompactEmptyAndExhausted(t *testing.T) {
	fs := dst.New(1)
	db := openTest(t, fs)
	stats, err := db.Compact(t.Context(), RetentionPolicy{})
	requireOK(t, err)
	h, err := db.Head("main")
	requireOK(t, err)
	if h != (Hash32{}) || stats.LiveChunks != 0 || stats.BeforeBytes != 8192 || stats.AfterBytes != 8192 {
		t.Fatal(h, stats)
	}
	p := append(refSuper(math.MaxUint64, Hash32{}, 8192), make([]byte, 4096)...)
	fs.Restore("last", p)
	last, err := Open("last", &Options{FS: fs})
	requireOK(t, err)
	defer last.Close()
	writes := fs.Writes
	_, err = last.Compact(t.Context(), RetentionPolicy{})
	wantErr(t, err, ErrGenerationOverflow)
	if fs.Writes != writes || !bytes.Equal(fs.Image("last"), p) {
		t.Fatal("generation overflow wrote candidate")
	}
}

func TestAutoDefaultsAndReservedLength(t *testing.T) {
	fs := dst.New(88)
	db, err := Open("default", &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: true}})
	requireOK(t, err)
	if db.auto.MinFileSize != 16<<20 || db.auto.GrowthFactor != 2 || db.auto.Cooldown != time.Minute {
		t.Fatal("automatic thresholds")
	}
	requireOK(t, db.Close())
	db, err = Open("reserved", &Options{FS: fs, AutoCompact: AutoCompactOptions{Enabled: true, MinFileSize: 32768, GrowthFactor: 1.0001}})
	requireOK(t, err)
	defer db.Close()
	requireOK(t, db.file.Truncate(65536))
	mustPut(t, db, "main", "small", nil)
	size, err := db.file.Size()
	requireOK(t, err)
	db.jobMu.Lock()
	defer db.jobMu.Unlock()
	if size < db.auto.MinFileSize || db.current.Load().store.Tail >= uint64(db.auto.MinFileSize) || db.job != nil {
		t.Fatal("reserved bytes triggered a job", size)
	}
}
