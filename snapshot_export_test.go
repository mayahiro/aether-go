package aether

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mayahiro/aether-go/internal/blake3"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/dst"
	"github.com/mayahiro/aether-go/internal/prolly"
	"github.com/mayahiro/aether-go/internal/storage"
)

func TestExportSnapshotRetention(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source")
	clock := &dst.Clock{}
	db, err := Open(path, &Options{Clock: clock})
	requireOK(t, err)
	defer db.Close()
	now := time.Now()
	var heads []Hash32
	var last []byte
	for i, age := range []time.Duration{96 * time.Hour, 47 * time.Hour, 46 * time.Hour} {
		clock.Time = now.Add(-age).UnixNano()
		last = bytes.Repeat([]byte{byte(i)}, 5000)
		heads = append(heads, mustPut(t, db, "main", "row", last))
	}
	clock.Time = now.Add(-45 * time.Hour).UnixNano()
	ro, err := OpenReadOnly(path)
	requireOK(t, err)
	defer ro.Close()
	source, err := os.ReadFile(path)
	requireOK(t, err)
	original := db.current.Load()
	for _, tc := range []struct {
		name   string
		export func(context.Context, string, SnapshotExportOptions) (CompactStats, error)
		policy RetentionPolicy
		kept   int
	}{
		{"one", db.ExportSnapshot, RetentionPolicy{KeepLastCommits: 1}, 1},
		{"writer-clock", db.ExportSnapshot, RetentionPolicy{KeepDuration: 3 * time.Hour}, 2},
		{"all", db.ExportSnapshot, RetentionPolicy{KeepAllHistory: true}, 3},
		{"observer-one", ro.ExportSnapshot, RetentionPolicy{KeepLastCommits: 1}, 1},
		{"observer-clock", ro.ExportSnapshot, RetentionPolicy{KeepDuration: 3 * time.Hour}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := path + "-" + tc.name
			requireOK(t, os.WriteFile(out, []byte("previous release"), 0644))
			stats, err := tc.export(t.Context(), out, SnapshotExportOptions{Policy: tc.policy})
			requireOK(t, err)
			info, err := os.Stat(out)
			requireOK(t, err)
			if info.Mode().Perm() != 0600 || stats.AfterBytes != info.Size() || stats.BeforeBytes != int64(len(source)) ||
				stats.ReclaimedBytes != max(0, stats.BeforeBytes-stats.AfterBytes) || stats.LiveChunks == 0 || stats.Duration <= 0 ||
				tc.kept == 1 && stats.ReclaimedBytes == 0 {
				t.Fatal(info, stats)
			}
			o, err := storage.Observe(t.Context(), out)
			requireOK(t, err)
			defer o.Close()
			if o.Slots[0] == nil || o.Slots[1] == nil || o.Slots[0].Generation != 1 || o.Slots[1].Generation != 2 || o.Names["main"] != heads[2] {
				t.Fatal(o.Slots, o.Names)
			}
			cuts := 0
			for range o.Meta.Entries("\x03") {
				cuts++
			}
			if tc.kept < len(heads) {
				if o.Flags != 2 || cuts != 1 {
					t.Fatal(o.Flags, cuts)
				}
			} else if o.Flags != 0 {
				t.Fatal(o.Flags)
			}
			copyDB, err := OpenReadOnly(out)
			requireOK(t, err)
			defer copyDB.Close()
			for i, h := range heads {
				s, err := copyDB.SnapshotAt(h)
				if i < len(heads)-tc.kept {
					wantErr(t, err, ErrCommitNotFound)
					continue
				}
				requireOK(t, err)
				v, ok, err := s.Get([]byte("row"))
				if err != nil || !ok || !bytes.Equal(v, bytes.Repeat([]byte{byte(i)}, len(last))) {
					t.Fatal(i, err)
				}
				requireOK(t, s.Close())
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(source, got) || original != db.current.Load() {
				t.Fatal("source changed", err)
			}
		})
	}
	for _, h := range heads {
		s, err := db.SnapshotAt(h)
		requireOK(t, err)
		requireOK(t, s.Close())
	}
}

func TestExportSnapshotValidationAndEmpty(t *testing.T) {
	fs := dst.New(1)
	fs.Restore("db", append(refSuper(math.MaxUint64, Hash32{}, 8192), make([]byte, 4096)...))
	db := openNamed(t, fs, "db")
	for _, branches := range [][]string{nil, {"main", "main"}} {
		stats, err := db.ExportSnapshot(t.Context(), "empty", SnapshotExportOptions{Branches: branches})
		requireOK(t, err)
		copyDB := openNamed(t, fs, "empty")
		head, err := copyDB.Head("main")
		if err != nil || head != (Hash32{}) || stats.LiveChunks != 0 || copyDB.current.Load().store.Generation != 2 {
			t.Fatal(head, stats, err)
		}
		requireOK(t, copyDB.Close())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := db.ExportSnapshot(ctx, "", SnapshotExportOptions{})
	wantErr(t, err, context.Canceled)
	for _, tc := range []struct {
		path string
		opts SnapshotExportOptions
		want error
	}{
		{"", SnapshotExportOptions{}, os.ErrInvalid},
		{"absent", SnapshotExportOptions{Branches: []string{"missing"}}, ErrBranchNotFound},
		{"absent", SnapshotExportOptions{Branches: []string{""}}, ErrInvalidBranchName},
		{"absent", SnapshotExportOptions{Policy: RetentionPolicy{KeepLastCommits: -1}}, ErrInvalidRetentionPolicy},
	} {
		_, err := db.ExportSnapshot(t.Context(), tc.path, tc.opts)
		wantErr(t, err, tc.want)
	}
	legacy := openNamed(t, basicFS{fs}, "legacy")
	_, err = legacy.ExportSnapshot(t.Context(), "absent", SnapshotExportOptions{})
	wantErr(t, err, ErrCompactUnsupported)
	if slices.Contains(fs.Names(), "absent") {
		t.Fatal(fs.Names())
	}
}

func TestExportSnapshotBranchMetadata(t *testing.T) {
	fs := dst.New(1)
	db := openNamed(t, fs, "db")
	old := mustPut(t, db, "main", "key", []byte("base"))
	main := mustPut(t, db, "main", "key", []byte("latest"))
	requireOK(t, db.Branch("draft", "main"))
	draft := mustPut(t, db, "draft", "draft", []byte("private"))
	g := db.current.Load()
	stage := &storage.Stage{Base: g.store, Meta: storage.EditMeta(g.store.Meta)}
	remote, err := stage.Put(chunk.EncodeCommit(Hash32{}, 5, []Hash32{old}))
	requireOK(t, err)
	pending, err := stage.Put(chunk.EncodeCommit(Hash32{}, 6, nil))
	requireOK(t, err)
	id := Hash32{1}
	conflict := ConflictHeads{id, "draft", draft, remote}
	stage.Meta.Set(conflict.key(), "")
	value := append(slices.Clone(pending[:]), bytes.Repeat([]byte{1}, 16)...)
	stage.Meta.Set(storage.BranchKey(5, id, "main"), string(append(value, 0, 0)))
	requireOK(t, db.publish(g, stage, "main", main))
	before := fs.Image("db")
	for _, tc := range []struct {
		name      string
		branches  []string
		keepDraft bool
	}{
		{"all", nil, true}, {"both", []string{"draft", "main"}, true}, {"main", []string{"main", "main"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{Branches: tc.branches, Policy: RetentionPolicy{KeepLastCommits: 1}})
			requireOK(t, err)
			out := openNamed(t, fs, "out")
			s := out.current.Load().store
			if _, ok := s.Meta.Get(conflict.key()); ok {
				t.Fatal("conflict retention", ok)
			}
			for range s.Meta.Entries("\x05") {
				t.Fatal("pending intent exported")
			}
			_, err = s.Lookup(pending)
			wantErr(t, err, ErrChunkNotFound)
			names, err := out.Branches()
			requireOK(t, err)
			if slices.Contains(names, "draft") != tc.keepDraft || !slices.Contains(names, "main") {
				t.Fatal(names)
			}
			dv, err := db.current.Load().store.Lookup(draft)
			requireOK(t, err)
			for _, h := range []Hash32{draft, dv.Root()} {
				_, err = s.Lookup(h)
				if tc.keepDraft {
					requireOK(t, err)
				} else {
					wantErr(t, err, ErrChunkNotFound)
				}
			}
			for _, h := range []Hash32{old, remote} {
				_, err := s.Lookup(h)
				wantErr(t, err, ErrChunkNotFound)
			}
			requireOK(t, out.Close())
		})
	}
	for _, tc := range []struct {
		branches []string
		err      error
	}{
		{[]string{"draft"}, ErrCannotDeleteMainBranch}, {[]string{"main", "missing"}, ErrBranchNotFound}, {[]string{"main", string([]byte{0xff})}, ErrInvalidBranchName},
	} {
		_, err := db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{Branches: tc.branches})
		wantErr(t, err, tc.err)
	}
	if !bytes.Equal(before, fs.Image("db")) {
		t.Fatal("source metadata changed")
	}
	_, err = db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	cs, err := db.Conflicts("draft")
	requireOK(t, err)
	if !slices.Equal(cs, []ConflictHeads{conflict}) {
		t.Fatal(cs)
	}
	for _, h := range []Hash32{old, remote} {
		snap, err := db.SnapshotAt(h)
		requireOK(t, err)
		requireOK(t, snap.Close())
	}
}

func TestExportSnapshotDuringUpdate(t *testing.T) {
	fs := dst.New(1)
	db := openNamed(t, fs, "db")
	base := mustPut(t, db, "main", "row", []byte("old"))
	started, resume := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	fs.Hook = func(point string) error {
		if point == "snapshot-file-before-truncate" {
			close(started)
			<-resume
		}
		return nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{Policy: RetentionPolicy{KeepDuration: 1}})
		done <- err
	}()
	await(t, started)
	latest := mustPut(t, db, "main", "row", []byte("new"))
	_, err := db.Compact(t.Context(), RetentionPolicy{KeepLastCommits: 1})
	requireOK(t, err)
	close(resume)
	requireOK(t, await(t, done))
	fs.Hook = nil
	out := openNamed(t, fs, "out")
	h, err := out.Head("main")
	if err != nil || h != base {
		t.Fatal(h, err)
	}
	h, err = db.Head("main")
	if err != nil || h != latest {
		t.Fatal(h, err)
	}
	db.writer.Lock()
	defer db.writer.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for _, policy := range []RetentionPolicy{{KeepLastCommits: 1}, {KeepAllHistory: true}} {
		_, err = db.ExportSnapshot(ctx, "with-writer", SnapshotExportOptions{Policy: policy})
		requireOK(t, err)
	}
}

func TestExportSnapshotPathAliases(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "source")
	link := filepath.Join(dir, "alias")
	requireOK(t, os.Symlink(path, link))
	db := openNamed(t, nil, link)
	mustPut(t, db, "main", "row", nil)
	ro, err := OpenReadOnly(link)
	requireOK(t, err)
	defer ro.Close()
	source, err := os.ReadFile(path)
	requireOK(t, err)
	protected := map[string][]byte{path: source, link: source}
	for _, base := range []string{path, link} {
		for _, suffix := range []string{".derived", ".lock"} {
			name := base + suffix
			_, err = db.ExportSnapshot(t.Context(), name, SnapshotExportOptions{})
			wantErr(t, err, os.ErrInvalid)
			data := []byte(filepath.Base(name))
			requireOK(t, os.WriteFile(name, data, 0600))
			protected[name] = data
		}
	}
	targets := []string{dir}
	for name := range protected {
		targets = append(targets, name)
		if name == link {
			continue
		}
		requireOK(t, os.Link(name, name+".hard"))
		targets = append(targets, name+".hard")
	}
	for _, name := range []string{"absent", "source", "source.derived"} {
		p := filepath.Join(dir, "symlink-"+name)
		requireOK(t, os.Symlink(name, p))
		targets = append(targets, p)
	}
	aliasDir := filepath.Join(dir, "alias-dir")
	requireOK(t, os.Symlink(dir, aliasDir))
	for _, name := range []string{"source", "alias.derived", "source.lock"} {
		targets = append(targets, filepath.Join(aliasDir, name))
	}
	for _, export := range []func(context.Context, string, SnapshotExportOptions) (CompactStats, error){db.ExportSnapshot, ro.ExportSnapshot} {
		for _, target := range targets {
			_, err := export(t.Context(), target, SnapshotExportOptions{})
			if err == nil {
				t.Fatalf("accepted %q", target)
			}
		}
	}
	for name, want := range protected {
		got, err := os.ReadFile(name)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal(name, err)
		}
	}
	files, err := filepath.Glob(filepath.Join(dir, ".aether-snapshot-*"))
	if err != nil || len(files) != 0 {
		t.Fatal(files, err)
	}
}

func TestExportSnapshotDanglingSidecar(t *testing.T) {
	for _, suffix := range []string{".derived", ".lock"} {
		t.Run(suffix, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "source.db")
			db := openNamed(t, nil, path)
			head := mustPut(t, db, "main", "row", nil)
			target := filepath.Join("missing", "release.db")
			requireOK(t, os.Symlink(target, path+suffix))

			out := filepath.Join(t.TempDir(), "release.db")
			_, err := db.ExportSnapshot(t.Context(), out, SnapshotExportOptions{})
			requireOK(t, err)
			copyDB, err := OpenReadOnly(out)
			requireOK(t, err)
			defer copyDB.Close()
			got, err := copyDB.Head("main")
			requireOK(t, err)
			if got != head {
				t.Fatalf("exported head = %v, want %v", got, head)
			}

			requireOK(t, os.Mkdir(filepath.Join(dir, "missing"), 0700))
			_, err = db.ExportSnapshot(t.Context(), filepath.Join(dir, target), SnapshotExportOptions{})
			wantErr(t, err, os.ErrInvalid)
		})
	}
}

func TestExportSnapshotCaseInsensitiveSidecars(t *testing.T) {
	dir := t.TempDir()
	db := openNamed(t, nil, filepath.Join(dir, "source.db"))
	_, err := os.Stat(filepath.Join(dir, "SOURCE.DB"))
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("requires a case-insensitive filesystem")
	}
	requireOK(t, err)
	fs := storage.OSFS{}
	for _, name := range []string{"SOURCE.DB.DERIVED", "SOURCE.DB.LOCK"} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(dir, name)
			work, err := fs.BeginSnapshot(db.current.Load().owner.file, out)
			if work != nil {
				defer work.Cleanup()
				defer work.Candidate().Close()
				t.Fatal("BeginSnapshot returned a candidate for a protected name")
			}
			wantErr(t, err, os.ErrInvalid)
			_, err = db.ExportSnapshot(t.Context(), out, SnapshotExportOptions{})
			wantErr(t, err, os.ErrInvalid)
			_, err = os.Lstat(out)
			wantErr(t, err, os.ErrNotExist)
			temps, err := filepath.Glob(filepath.Join(dir, ".aether-snapshot-*"))
			requireOK(t, err)
			if len(temps) != 0 {
				t.Fatalf("snapshot candidates left behind: %v", temps)
			}
		})
	}
}

func TestExportSnapshotFailureAtomicity(t *testing.T) {
	for _, point := range []string{"snapshot-file-mid-log", "snapshot-file-before-sync", "snapshot-file-before-map", "snapshot-before-rename", "snapshot-before-directory-sync"} {
		for _, cancelled := range []bool{false, true} {
			if cancelled && point == "snapshot-before-directory-sync" {
				continue
			}
			name := point
			if cancelled {
				name += "/cancel"
			}
			t.Run(name, func(t *testing.T) {
				fs := dst.New(1)
				db := openNamed(t, fs, "source")
				mustPut(t, db, "main", "row", nil)
				before := fs.Image("source")
				old := []byte("previous release")
				fs.Restore("out", old)
				names := fs.Names()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				fs.Hook = func(p string) error {
					if p == point {
						if cancelled {
							cancel()
							return nil
						}
						return io.ErrClosedPipe
					}
					return nil
				}
				_, err := db.ExportSnapshot(ctx, "out", SnapshotExportOptions{})
				fs.Hook = nil
				if cancelled {
					wantErr(t, err, context.Canceled)
				} else {
					wantErr(t, err, io.ErrClosedPipe)
				}
				if point == "snapshot-before-directory-sync" {
					wantErr(t, err, ErrCompactUnknown)
					copyDB := openNamed(t, fs, "out")
					h, err := copyDB.Head("main")
					if err != nil || h != db.current.Load().names["main"] {
						t.Fatal(h, err)
					}
				} else if !bytes.Equal(old, fs.Image("out")) {
					t.Fatal("old output lost")
				}
				if !slices.Equal(fs.Names(), names) || !bytes.Equal(before, fs.Image("source")) {
					t.Fatal(fs.Names())
				}
				mustPut(t, db, "main", "still writable", nil)
			})
		}
	}
}

func TestExportSnapshotConcurrentTarget(t *testing.T) {
	for _, mode := range []string{"create", "replace", "unlocked", "removed"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			src := openNamed(t, nil, filepath.Join(dir, "source"))
			path := filepath.Join(dir, "out")
			fs := storage.OSFS{}
			if mode == "replace" || mode == "removed" {
				requireOK(t, os.WriteFile(path, []byte("old"), 0600))
			}
			work, err := fs.BeginSnapshot(src.current.Load().owner.file, path)
			requireOK(t, err)
			defer func() { requireOK(t, work.Cleanup()) }()
			_, err = work.Candidate().WriteAt([]byte("new"), 0)
			requireOK(t, err)
			requireOK(t, work.Candidate().Close())
			if mode == "replace" || mode == "removed" {
				_, err = fs.OpenOwned(path)
				wantErr(t, err, ErrAlreadyOpen)
				requireOK(t, os.Rename(path, path+".old"))
			}
			if mode == "unlocked" {
				requireOK(t, os.WriteFile(path, []byte("other"), 0600))
			}
			if mode == "removed" || mode == "unlocked" {
				requireOK(t, work.Publish(t.Context()))
				v, err := os.ReadFile(path)
				if err != nil || string(v) != "new" {
					t.Fatal(string(v), err)
				}
				return
			}
			writer := openNamed(t, nil, path)
			wantErr(t, work.Publish(t.Context()), ErrAlreadyOpen)
			h := mustPut(t, writer, "main", "after", nil)
			requireOK(t, writer.SyncToDisk(t.Context()))
			requireOK(t, writer.Close())
			reopened := openNamed(t, nil, path)
			if got, err := reopened.Head("main"); err != nil || got != h {
				t.Fatal(got, err)
			}
		})
	}
}

func TestExportSnapshotRechecksNamespace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "source")
	db := openNamed(t, nil, path)
	mustPut(t, db, "main", "row", nil)
	fs := storage.OSFS{}
	for _, mode := range []string{"symlink", "hardlink", "candidate", "parent"} {
		t.Run(mode, func(t *testing.T) {
			parent := t.TempDir()
			alias := parent + "-link"
			if err := os.Symlink(parent, alias); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Remove(alias) })
			out := filepath.Join(alias, "release")
			w, err := fs.BeginSnapshot(db.current.Load().owner.file, out)
			requireOK(t, err)
			f := w.Candidate()
			_, err = f.WriteAt([]byte("candidate"), 0)
			requireOK(t, err)
			requireOK(t, f.Sync())
			requireOK(t, f.Close())
			temps, err := filepath.Glob(filepath.Join(parent, ".aether-snapshot-*"))
			if err != nil || len(temps) != 1 {
				t.Fatal(temps, err)
			}
			switch mode {
			case "symlink":
				requireOK(t, os.Symlink(path, out))
			case "hardlink":
				requireOK(t, os.Link(path, out))
			case "candidate":
				requireOK(t, os.Rename(temps[0], temps[0]+"-moved"))
				requireOK(t, os.WriteFile(temps[0], []byte("foreign"), 0600))
			case "parent":
				requireOK(t, os.Remove(alias))
				requireOK(t, os.Symlink(dir, alias))
			}
			if err := w.Publish(t.Context()); err == nil {
				t.Fatal("published after namespace change")
			}
			requireOK(t, w.Cleanup())
			if mode == "candidate" {
				raw, err := os.ReadFile(temps[0])
				if err != nil || string(raw) != "foreign" {
					t.Fatal("cleaned foreign file", err)
				}
			} else if _, err = os.Lstat(temps[0]); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("candidate left", err)
			}
			if mode == "symlink" || mode == "hardlink" {
				st, err := os.Stat(out)
				requireOK(t, err)
				src, err := os.Stat(path)
				requireOK(t, err)
				if !os.SameFile(src, st) {
					t.Fatal("replaced protected alias")
				}
			}
		})
	}
}

func TestExportSnapshotCrashAtRename(t *testing.T) {
	for _, mode := range []dst.Mode{dst.Drop, dst.Full} {
		fs := dst.New(1)
		old := openNamed(t, fs, "out")
		prev := mustPut(t, old, "main", "row", []byte("old"))
		requireOK(t, old.Close())
		db := openNamed(t, fs, "source")
		next := mustPut(t, db, "main", "row", []byte("new"))
		source := fs.Image("source")
		fs.Hook = func(point string) error {
			if point == "snapshot-before-directory-sync" {
				fs.Crash(mode)
				return dst.ErrInjectedCrash
			}
			return nil
		}
		if !stopped(func() { _, _ = db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{}) }) {
			t.Fatal("missed crash")
		}
		fs.Hook = nil
		if !bytes.Equal(source, fs.Image("source")) || !slices.Equal(fs.Names(), []string{"out", "source"}) {
			t.Fatal(mode, fs.Names())
		}
		out := openNamed(t, fs, "out")
		h, err := out.Head("main")
		want := prev
		if mode == dst.Full {
			want = next
		}
		if err != nil || h != want {
			t.Fatal(mode, h, err)
		}
	}
}

func TestExportSnapshotRefsResolveMissingData(t *testing.T) {
	fs := dst.New(7)
	db := openNamed(t, fs, "db")
	g := db.current.Load()
	b := newReceived(g.store)
	id := Hash32{1}
	head := receiveTestCommit(t, b, id, 2, Hash32{})
	boundary := strings.Repeat("a", 160) + "000"
	key := []byte(boundary)
	leaf := chunk.EncodeTree(0, []chunk.Item{{Key: key, Val: head[:]}})
	target := Hash32(blake3.Sum256(leaf))
	owner := receiveTestCommit(t, b, id, 3, target)
	stage, err := b.stage()
	requireOK(t, err)
	refs, err := prolly.Build(stage, []prolly.Mutation{
		{Key: []byte("a"), Val: head[:]},
		{Key: key, Val: head[:]},
		{Key: []byte("main"), Val: owner[:]},
	})
	requireOK(t, err)
	requireOK(t, db.persist(g, stage, refs, map[string]Hash32{"a": head, boundary: head, "main": owner}))
	before := fs.Image("db")
	if !db.current.Load().store.Meta.Target(target) {
		t.Fatal("fixture needs a deferred data root")
	}
	_, err = db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{Branches: []string{boundary, "main"}})
	requireOK(t, err)
	out := openNamed(t, fs, "out")
	store := out.current.Load().store
	if store.Flags != 0 || store.Meta.Remote != (Hash32{}) || !bytes.Equal(before, fs.Image("db")) {
		t.Fatal("unresolved or leaked metadata", store.Super)
	}
	s, err := out.SnapshotAt(owner)
	requireOK(t, err)
	defer s.Close()
	value, ok, err := s.Get(key)
	if err != nil || !ok || !bytes.Equal(value, head[:]) {
		t.Fatal("shared refs/data leaf", value, err)
	}
}

func TestExportSingleBranchWithConflict(t *testing.T) {
	db, fs, _, c := conflictFixture(t, "main", false)
	policy := RetentionPolicy{KeepLastCommits: 1}
	_, err := db.ExportSnapshot(t.Context(), "out", SnapshotExportOptions{Policy: policy})
	requireOK(t, err)
	out := openNamed(t, fs, "out")
	checkConflictHeads(t, out, "main")
	g := out.current.Load()
	if g.names["main"] != c.LocalHead {
		t.Fatal(g.names)
	}
	o := storage.Observation{Store: g.store, Names: g.names}
	stats, _, err := o.Physical()
	requireOK(t, err)
	if stats[chunk.Commit].Count != 1 {
		t.Fatal(stats)
	}
	_, err = out.SnapshotAt(c.RemoteHead)
	wantErr(t, err, ErrCommitNotFound)
	_, err = db.Compact(t.Context(), policy)
	requireOK(t, err)
	checkConflictHeads(t, db, "main", c)
	s, err := db.SnapshotAt(c.RemoteHead)
	requireOK(t, err)
	requireOK(t, s.Close())
}
