package ctl

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	a "github.com/mayahiro/aether-go"
	"github.com/mayahiro/aether-go/gcsremote"
	"github.com/mayahiro/aether-go/httpcas"
	"github.com/mayahiro/aether-go/internal/chunk"
	"github.com/mayahiro/aether-go/internal/protocol"
	"github.com/mayahiro/aether-go/internal/storage"
	"github.com/mayahiro/aether-go/s3remote"
)

type usage string

func (e usage) Error() string { return string(e) }

type options struct {
	allowInsecureHTTP, insecureFlagSet                                                                   bool
	endpointSet, regionSet                                                                               bool
	branches                                                                                             []string
	spec                                                                                                 *commandSpec
	cmd, action, db, table, at, branch, from, to, out, kind, definition, model, remote, endpoint, region string
	limit, keep, concurrency                                                                             int
	duration                                                                                             time.Duration
	strict, noHistoryCut, verifyIndexes, withIndex, json, all, partial, help, preserveHistory            bool
}

func (x options) commandPath() string {
	if x.action != "" {
		return x.cmd + " " + x.action
	}
	return x.cmd
}

func helpRequested(f *flag.FlagSet, args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch arg {
		case "--":
			return false
		case "-h", "--help":
			return true
		}
		if !strings.HasPrefix(arg, "-") || strings.Contains(arg, "=") {
			continue
		}
		name := strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-")
		if v := f.Lookup(name); v != nil {
			b, ok := v.Value.(interface{ IsBoolFlag() bool })
			if !ok || !b.IsBoolFlag() {
				i++
			}
		}
	}
	return false
}

func parse(args []string) (options, error) {
	var x options
	if len(args) == 0 {
		return x, usage("expected a command and database path")
	}
	explicitHelp := args[0] == "help"
	if explicitHelp {
		args = args[1:]
	}
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		x.help = true
		return x, nil
	}
	x.spec = namedCommand(commands, args[0])
	if x.spec == nil {
		return x, usage("unknown command " + args[0])
	}
	x.cmd, args = args[0], args[1:]
	if x.spec.actions != nil {
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			if explicitHelp || len(args) > 0 && (args[0] == "-h" || args[0] == "--help") {
				x.help = true
				return x, nil
			}
			return x, usage("expected an action for " + x.cmd)
		}
		action := namedCommand(x.spec.actions, args[0])
		if action == nil {
			return x, usage("unknown action " + args[0])
		}
		x.spec = action
		x.action, args = args[0], args[1:]
	}
	f := x.spec.flagSet(&x)
	if explicitHelp || helpRequested(f, args) {
		if explicitHelp && len(args) != 0 {
			return x, usage("unexpected arguments after help topic")
		}
		x.help = true
		return x, nil
	}
	if e := f.Parse(args); e != nil {
		return x, usage(e.Error())
	}
	if f.NArg() != 1 {
		return x, usage("expected one database path after flags")
	}
	x.db = f.Arg(0)
	for _, name := range x.spec.required {
		if f.Lookup(name).Value.String() == "" {
			return x, usage("--" + name + " is required")
		}
	}
	set := map[string]bool{}
	f.Visit(func(v *flag.Flag) { set[v.Name] = true })
	x.endpointSet, x.regionSet = set["endpoint"], set["region"]
	x.insecureFlagSet = set["allow-insecure-http"]
	switch {
	case x.concurrency < 0:
		return x, usage("--concurrency must be nonnegative")
	case x.cmd == "derived" && x.action == "clean" && x.table == "" && (set["at"] || set["definition"] || set["table"]):
		return x, usage("scoped clean requires --table")
	case x.limit < 0 || x.keep < 0 || x.duration < 0:
		return x, usage("negative limit or retention")
	case x.all && (set["keep-last"] || set["keep-duration"]):
		return x, usage("--keep-all conflicts with --keep-last and --keep-duration")
	case x.action == "rebuild":
		if !slices.Contains([]string{"all", "columnar", "fts", "vector"}, x.kind) || x.kind != "columnar" && x.definition == "" {
			return x, usage("rebuild requires a valid --kind and a search --definition for indexed kinds")
		}
	}
	return x, nil
}

func (x options) loadDefinition() (*a.SearchDefinition, error) {
	if x.definition == "" {
		return nil, nil
	}
	b, e := os.ReadFile(x.definition)
	if e != nil {
		return nil, e
	}
	var d a.SearchDefinition
	e = json.Unmarshal(b, &d)
	return &d, e
}

type bearer struct {
	token     string
	transport http.RoundTripper
}

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.transport.RoundTrip(r)
}
func (x options) client() (a.Remote, error) {
	u, e := url.Parse(x.remote)
	if e != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, usage("invalid remote URL")
	}
	if u.Scheme == "gs" {
		if x.allowInsecureHTTP || x.insecureFlagSet {
			return nil, usage("--allow-insecure-http is not valid for gs:// remotes")
		}
		if u.Host == "" || u.ForceQuery || strings.Contains(x.remote, "#") {
			return nil, usage("invalid remote URL")
		}
		if x.regionSet {
			return nil, usage("--region is only valid for s3:// remotes")
		}
		return gcsremote.NewClient(gcsremote.Config{Endpoint: x.endpoint, Bucket: u.Host, Prefix: u.Path, HeadConcurrency: x.concurrency})
	}
	if u.Scheme == "s3" {
		if !x.endpointSet {
			x.endpoint = os.Getenv("AWS_ENDPOINT_URL")
		}
		if !x.regionSet {
			x.region = os.Getenv("AWS_REGION")
		}
		region := x.region
		if region == "" {
			region = "us-east-1"
		}
		endpoint := x.endpoint
		if endpoint == "" {
			endpoint = "https://s3." + region + ".amazonaws.com"
		}
		return s3remote.NewClient(s3remote.Config{
			Endpoint: endpoint, Region: region, Bucket: u.Host, Prefix: strings.TrimPrefix(u.Path, "/"),
			PathStyle: x.endpoint != "", HeadConcurrency: x.concurrency, AllowInsecureHTTP: x.allowInsecureHTTP,
			Credentials: s3remote.Credentials{AccessKeyID: os.Getenv("AWS_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), SessionToken: os.Getenv("AWS_SESSION_TOKEN")},
		})
	}
	var cfg httpcas.Config
	if token := os.Getenv("AETHER_REMOTE_TOKEN"); token != "" {
		if u.Scheme != "https" && !x.allowInsecureHTTP {
			return nil, usage("HTTP bearer token requires https:// or --allow-insecure-http")
		}
		cfg.HTTPClient = &http.Client{Transport: bearer{token, protocol.PooledTransport(http.DefaultTransport, x.concurrency)}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return httpcas.NewClient(x.remote, cfg)
}

var strictBoundary = errors.New("aether: incomplete closure at declared boundaries")

type existingFS struct{ storage.OSFS }

func (fs existingFS) OpenOwned(path string) (storage.File, error) {
	return fs.OpenExistingDatabase(path)
}

type pullFS struct {
	storage.OSFS
	ctx    context.Context
	remote a.Remote
	branch string
}

func (fs pullFS) OpenOwned(path string) (storage.File, error) {
	f, err := fs.OpenExistingDatabase(path)
	if !errors.Is(err, os.ErrNotExist) {
		return f, err
	}
	ref, err := fs.remote.GetRef(fs.ctx, fs.branch)
	if err != nil {
		return nil, err
	}
	if ref.Commit != nil {
		p, err := fs.remote.GetChunk(fs.ctx, *ref.Commit)
		if err != nil {
			return nil, err
		}
		if err = protocol.ValidateChunk(*ref.Commit, p); err != nil {
			return nil, err
		}
		if chunk.View(p).Kind() != chunk.Commit {
			return nil, a.ErrCorruptChunk
		}
	}
	return fs.OSFS.OpenOwned(path)
}

func execute(ctx context.Context, x options) (value any, err error) {
	var remote a.Remote
	if x.cmd == "sync" {
		remote, err = x.client()
		if err != nil {
			return nil, err
		}
	}
	spec := x.spec
	if spec == nil {
		spec = namedCommand(commands, x.cmd)
		if spec != nil && spec.actions != nil {
			spec = namedCommand(spec.actions, x.action)
		}
	}
	if spec == nil {
		return nil, usage("unknown command or action")
	}
	if x.cmd == "snapshot" {
		return snapshot(ctx, x)
	}
	if spec.access == readOnly {
		o, e := storage.Observe(ctx, x.db)
		if e != nil {
			return nil, e
		}
		defer o.Close()
		switch x.cmd {
		case "inspect":
			return inspect(ctx, o, x)
		case "verify":
			return verify(ctx, o, x)
		case "branches":
			return branches(o)
		case "log":
			return history(o, x)
		case "diff":
			return diff(o, x)
		case "export":
			return export(ctx, o, x)
		case "sync":
			return status(ctx, o, x, remote)
		}
		return nil, usage("unknown read-only command")
	}
	if x.cmd == "index" {
		return runIndex(ctx, x)
	}
	opts := &a.Options{FS: existingFS{}}
	if x.cmd == "sync" && x.action == "pull" {
		opts.FS = pullFS{ctx: ctx, remote: remote, branch: x.branch}
	}
	db, e := a.Open(x.db, opts)
	if e != nil {
		return nil, e
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	switch x.cmd {
	case "compact":
		stats, err := db.Compact(ctx, x.retention())
		return compactResult(stats), err
	case "derived":
		return runDerived(ctx, db, x)
	case "sync":
		var result a.SyncResult
		opts := a.SyncOptions{Concurrency: x.concurrency, PreserveHistoryBoundaries: x.preserveHistory}
		if x.action == "push" {
			result, e = db.Push(ctx, remote, x.branch, opts)
		} else {
			if x.partial {
				opts.Mode = a.SyncPartial
			}
			result, e = db.Pull(ctx, remote, x.branch, opts)
		}
		r := obj{"branch": x.branch, "local_head": address(result.LocalHead), "operation_id": result.Remote.Version}
		var unknown *a.SyncOutcomeUnknownError
		if errors.As(e, &unknown) {
			r["operation_id"] = unknown.Version
		}
		return r, e
	}
	return nil, usage("unknown command")
}
func (x options) retention() a.RetentionPolicy {
	return a.RetentionPolicy{KeepAllHistory: x.all, KeepLastCommits: x.keep, KeepDuration: x.duration}
}

func compactResult(stats a.CompactStats) obj {
	return obj{
		"before_bytes":    stats.BeforeBytes,
		"after_bytes":     stats.AfterBytes,
		"reclaimed_bytes": stats.ReclaimedBytes,
		"live_chunks":     stats.LiveChunks,
		"duration_ns":     stats.Duration.Nanoseconds(),
	}
}

func snapshot(ctx context.Context, x options) (_ any, err error) {
	db, err := a.OpenReadOnlyContext(ctx, x.db)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	branches := slices.Clone(x.branches)
	if len(branches) == 0 {
		branches, err = db.Branches()
		if err != nil {
			return nil, err
		}
	} else {
		slices.Sort(branches)
		branches = slices.Compact(branches)
	}
	stats, err := db.ExportSnapshot(ctx, x.out, a.SnapshotExportOptions{Policy: x.retention(), Branches: x.branches, WriteChunkIndex: x.withIndex})
	if err != nil && !errors.Is(err, a.ErrChunkIndexPublish) {
		return nil, err
	}
	result := compactResult(stats)
	if x.withIndex && err == nil {
		result["chunk_index_bytes"] = storage.ChunkIndexSize(stats.LiveChunks)
	}
	result["out"] = x.out
	result["branches"] = branches
	return result, err
}

func runDerived(ctx context.Context, db *a.DB, x options) (any, error) {
	if x.table == "" {
		return obj{"table": x.table}, db.CleanDerived(nil)
	}
	def, err := x.loadDefinition()
	if err != nil {
		return nil, err
	}
	var snap a.Snapshot
	h, err := resolveRef(x.at, db.Head, func(id a.Hash32) error {
		var e error
		snap, e = db.SnapshotAtContext(ctx, id)
		return e
	})
	if snap != nil {
		defer snap.Close()
	}
	if err != nil {
		return nil, err
	}
	if h == (a.Hash32{}) {
		return nil, a.ErrTableNotFound
	}
	if snap == nil {
		snap, err = db.SnapshotAtContext(ctx, h)
		if err != nil {
			return nil, err
		}
		defer snap.Close()
	}
	schema, err := snap.Schema()
	if err != nil {
		return nil, err
	}
	table := namedTable(schema, x.table)
	if table == nil {
		return nil, a.ErrTableNotFound
	}
	sh, err := a.SchemaDigest(*schema)
	if err != nil {
		return nil, err
	}
	keys, err := a.DerivedIndexKeys(h, sh, table.TableID, def)
	if err != nil {
		return nil, err
	}
	if x.action == "clean" {
		if def == nil {
			if err := checkColumnEntries(db, h, sh, schema); err != nil {
				return nil, err
			}
		}
		return obj{"table": x.table}, db.CleanDerived(keys)
	}
	var model *a.StaticEmbedder
	if x.model != "" {
		raw, err := os.ReadFile(x.model)
		if err != nil {
			return nil, err
		}
		model, err = a.NewStaticEmbedder(raw)
		if err != nil {
			return nil, err
		}
	}
	return obj{"commit": address(h), "table": x.table}, db.RebuildDerived(ctx, a.QueryTarget{Commit: h}, table.TableID, x.kind, def, model)
}

func checkColumnEntries(db *a.DB, head, sh a.Hash32, schema *a.Schema) error {
	entries, err := db.DerivedEntries()
	if err != nil {
		return err
	}
	for _, table := range schema.Tables {
		keys, err := a.DerivedIndexKeys(head, sh, table.TableID, nil)
		if err != nil {
			return err
		}
		delete(entries, keys["columnar"])
	}
	for _, commit := range entries {
		if commit == head {
			return errors.New("search --definition required to identify derived entries")
		}
	}
	return nil
}

func kind(e error) string {
	if errors.Is(e, a.ErrBranchNotFound) {
		return "not_found"
	}
	for _, v := range []struct {
		e error
		k string
	}{{a.ErrAlreadyOpen, "already_open"}, {a.ErrCorruptChunk, "corrupt_chunk"}, {a.ErrRefConflict, "ref_conflict"}, {a.ErrSyncOutcomeUnknown, "sync_outcome_unknown"}, {a.ErrCorrupt, "corrupt"}, {os.ErrNotExist, "not_found"}, {a.ErrChunkNotFound, "missing_chunk"}, {a.ErrMissingLocalChunks, "missing_chunk"}, {a.ErrModelMismatch, "model_mismatch"}, {strictBoundary, "incomplete_closure"}} {
		if errors.Is(e, v.e) {
			return v.k
		}
	}
	return "execution"
}
func Run(ctx context.Context, args []string, out, stderr io.Writer) int {
	x, e := parse(args)
	if e == nil && x.help {
		if _, err := io.WriteString(out, helpText(x)); err != nil {
			return 1
		}
		return 0
	}
	jsonMode := x.json
	if e != nil {
		for _, arg := range args {
			name, value, explicit := strings.Cut(arg, "=")
			if name == "--json" || name == "-json" {
				if !explicit {
					jsonMode = true
				} else if enabled, err := strconv.ParseBool(value); err == nil {
					jsonMode = enabled
				}
			}
		}
	}
	var result any
	if e == nil {
		result, e = execute(ctx, x)
	}
	code := 0
	state := obj{"ok": e == nil, "result": result}
	if e != nil {
		code = 1
		k := kind(e)
		var arg usage
		if errors.As(e, &arg) {
			code = 2
			k = "arguments"
			hint := strings.TrimSpace("aetherctl help " + x.commandPath())
			e = fmt.Errorf("%w\nsee: %s", e, hint)
		} else if errors.Is(e, strictBoundary) {
			code = 3
		}
		state["error"] = obj{"kind": k, "message": e.Error()}
	}
	if jsonMode {
		if json.NewEncoder(out).Encode(state) != nil {
			return 1
		}
	} else if code == 3 {
		if human(out, state) != nil {
			return 1
		}
	} else if e != nil {
		fmt.Fprintln(stderr, e)
	} else {
		if human(out, result) != nil {
			return 1
		}
	}
	return code
}

func human(w io.Writer, v any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	var data any
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.UseNumber()
	if e = d.Decode(&data); e != nil {
		return e
	}
	var lines func(any, string) error
	lines = func(v any, indent string) error {
		switch x := v.(type) {
		case map[string]any:
			for _, k := range slices.Sorted(maps.Keys(x)) {
				if _, e := fmt.Fprintf(w, "%s%s  ", indent, k); e != nil {
					return e
				}
				if e := lines(x[k], indent+"  "); e != nil {
					return e
				}
			}
		case []any:
			if len(x) == 0 {
				_, e := fmt.Fprintln(w, "[]")
				return e
			}
			for _, row := range x {
				if _, e := fmt.Fprintln(w); e != nil {
					return e
				}
				if e := lines(row, indent); e != nil {
					return e
				}
			}
		default:
			_, e := fmt.Fprintln(w, v)
			return e
		}
		return nil
	}
	return lines(data, "")
}
