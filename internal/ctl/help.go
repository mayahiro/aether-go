package ctl

import (
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
)

type access string

const (
	readOnly access = "read-only, no lock"
	writes   access = "writes, locks db"
	creates  access = "writes, locks db, may create db"
)

type commandSpec struct {
	name, summary string
	access        access
	flags         func(*flag.FlagSet, *options)
	required      []string
	result        string
	example       string
	actions       []commandSpec
}

func tableFlag(f *flag.FlagSet, x *options) {
	f.StringVar(&x.table, "table", "", "Schema table name")
}

func atFlag(f *flag.FlagSet, x *options) {
	f.StringVar(&x.at, "at", "main", "Select a snapshot by <ref>")
}

func definitionFlag(f *flag.FlagSet, x *options) {
	f.StringVar(&x.definition, "definition", "", "Path to search definition JSON for this table")
}

func branchFlag(f *flag.FlagSet, x *options) {
	f.StringVar(&x.branch, "branch", "main", "Local branch name")
}

func retentionFlags(f *flag.FlagSet, x *options) {
	f.BoolVar(&x.all, "keep-all", false, "Keep all history (also the default policy). Exclusive with --keep-last and --keep-duration")
	f.IntVar(&x.keep, "keep-last", 0, "Retain the most recent N commits (>= 0)")
	f.DurationVar(&x.duration, "keep-duration", 0, "Retain history within this Go duration (>= 0, e.g. 24h)")
}

func remoteFlags(f *flag.FlagSet, x *options) {
	branchFlag(f, x)
	f.BoolVar(&x.allowInsecureHTTP, "allow-insecure-http", false, "Allow plaintext HTTP for S3 signatures or HTTP bearer tokens on local emulators only. Invalid for gs://")
	f.StringVar(&x.remote, "remote", "", "CAS URL (https://host/path, s3://bucket/prefix or gs://bucket/prefix)")
	f.StringVar(&x.endpoint, "endpoint", "", "Storage endpoint. S3 uses AWS_ENDPOINT_URL or the regional AWS endpoint. GCS uses STORAGE_EMULATOR_HOST or the production endpoint")
	f.StringVar(&x.region, "region", "", "S3 signing region (AWS_REGION, otherwise us-east-1). For R2 set AWS_REGION=auto")
}

func transferFlags(f *flag.FlagSet, x *options) {
	remoteFlags(f, x)
	f.IntVar(&x.concurrency, "concurrency", 0, "Max concurrent chunk transfers (0 uses default 16, >= 0)")
}

const compactResultFields = "before_bytes, after_bytes, reclaimed_bytes, live_chunks, duration_ns"

var commands = []commandSpec{
	{name: "inspect", summary: "Inspect the committed generation, physical storage, chunk index and derived indexes", access: readOnly,
		flags:  func(f *flag.FlagSet, x *options) { tableFlag(f, x); atFlag(f, x); definitionFlag(f, x) },
		result: "format, flags, generation, slots, branch_count, committed_bytes, uncommitted_tail, chunk_kinds, dead_ratio, local_only, derived, chunk_index"},
	{name: "verify", summary: "Verify the selected generation and report every declared boundary", access: readOnly,
		flags: func(f *flag.FlagSet, x *options) {
			f.BoolVar(&x.verifyIndexes, "verify-indexes", false, "Cross-check secondary indexes at every branch head")
			f.BoolVar(&x.strict, "strict", false, "Require missing == 0. Retention history_cut boundaries are allowed")
			f.BoolVar(&x.noHistoryCut, "no-history-cut", false, "Require history_cut == 0. Combine with --strict for local closure and full history")
		}, result: "optional indexes_verified when requested, generation, boundaries (owner, target, role, slot, reason), missing_count, history_cut_count. Exit 3 includes both counts",
		example: "--strict"},
	{name: "branches", summary: "List local branch heads in name order", access: readOnly,
		result: "array of name, commit, timestamp_ns"},
	{name: "log", summary: "Walk locally available commit history", access: readOnly,
		flags: func(f *flag.FlagSet, x *options) {
			branchFlag(f, x)
			f.IntVar(&x.limit, "limit", 20, "Maximum commits (>= 0)")
		}, result: "array of commit, parents (including declared boundaries), timestamp_ns, root, table_root, schema", example: "--branch main"},
	{name: "diff", summary: "Compare raw KV entries, or table rows with --table", access: readOnly,
		flags: func(f *flag.FlagSet, x *options) {
			f.StringVar(&x.from, "from", "", "Starting <ref>")
			f.StringVar(&x.to, "to", "", "Ending <ref>")
			tableFlag(f, x)
			f.IntVar(&x.limit, "limit", 100, "Maximum changes (>= 0)")
		}, required: []string{"from", "to"}, result: "array of key (Base64), op, old and/or new", example: "--from branch:before --to main"},
	{name: "export", summary: "Export table rows to a separate 0600 JSONL file", access: readOnly,
		flags: func(f *flag.FlagSet, x *options) {
			tableFlag(f, x)
			atFlag(f, x)
			f.StringVar(&x.out, "out", "", "Unlocked JSONL path, distinct from the DB, .derived, .lock and .cidx, including aliases, symlinks and hard links")
		}, required: []string{"table", "out"}, result: "rows, commit. JSONL key and bytes use Base64, int64/uint64/timestamp_ns use decimal strings, hash32 uses lowercase hex, nonfinite float64 uses \"NaN\"/\"+Inf\"/\"-Inf\", NULL is null",
		example: "--table Order --out rows.jsonl"},
	{name: "snapshot", summary: "Write a standalone database with selected branches and history", access: readOnly,
		flags: func(f *flag.FlagSet, x *options) {
			retentionFlags(f, x)
			f.BoolVar(&x.withIndex, "with-index", false, "Also publish the portable chunk index beside the snapshot")
			f.StringVar(&x.out, "out", "", "Unlocked output snapshot DB path (0600), distinct from the DB, .derived, .lock and .cidx")
			f.Func("branch", "Branch `name` to include (repeatable, defaults to all branches, must include main)", func(name string) error {
				x.branches = append(x.branches, name)
				return nil
			})
		}, required: []string{"out"}, result: "out, branches, " + compactResultFields + ", optional chunk_index_bytes", example: "--out release.db --keep-last 1 --branch main"},
	{name: "compact", summary: "Compact storage with the requested retention policy", access: writes,
		flags: retentionFlags, result: compactResultFields, example: "--keep-last 10"},
	{name: "index", summary: "Manage the portable chunk index", actions: []commandSpec{
		{name: "build", summary: "Verify the database and publish its chunk index", access: writes, result: "generation, entries, bytes"},
		{name: "clean", summary: "Remove a recognized chunk index", access: writes, result: "removed"},
	}},
	{name: "derived", summary: "Manage the local derived index sidecar", actions: []commandSpec{
		{name: "rebuild", summary: "Build derived indexes at a snapshot", access: writes,
			flags: func(f *flag.FlagSet, x *options) {
				tableFlag(f, x)
				atFlag(f, x)
				definitionFlag(f, x)
				f.StringVar(&x.kind, "kind", "all", "Index kind: all|columnar|fts|vector. Every kind except columnar requires --definition")
				f.StringVar(&x.model, "model", "", "Static model file for automatic embedding (required for auto-embedded vectors)")
			}, required: []string{"table"}, result: "table, commit", example: "--kind columnar --table Order"},
		{name: "clean", summary: "Remove selected indexes or the whole sidecar (an absent sidecar is OK for whole-file cleanup)", access: writes,
			flags:  func(f *flag.FlagSet, x *options) { tableFlag(f, x); atFlag(f, x); definitionFlag(f, x) },
			result: "table. Omit --table to remove the whole sidecar. --at or --definition requires --table. Supply --definition if the selected commit contains unidentified indexes", example: "--table Order"},
	}},
	{name: "sync", summary: "Inspect or transfer branch state using a remote CAS", actions: []commandSpec{
		{name: "status", summary: "Compare local and remote heads (--partial is pull-only)", access: readOnly,
			flags: remoteFlags, required: []string{"remote"}, result: "local_head, remote_head, ahead, behind, boundaries, pending_cas, optional reason", example: "--remote s3://bucket/data"},
		{name: "push", summary: "Publish local branch state (--partial is pull-only, exit 2 on push)", access: writes,
			flags: transferFlags, required: []string{"remote"}, result: "branch, local_head, operation_id", example: "--remote s3://bucket/data"},
		{name: "pull", summary: "Fetch remote state without retrying pending publications. Validate the remote before creating an absent DB", access: creates,
			flags: func(f *flag.FlagSet, x *options) {
				transferFlags(f, x)
				f.BoolVar(&x.preserveHistory, "preserve-history-boundaries", false, "Keep existing retention history_cut boundaries during a full pull")
				f.BoolVar(&x.partial, "partial", false, "Fetch partial history and declare missing edges (pull only)")
			}, required: []string{"remote"}, result: "branch, local_head, operation_id", example: "--remote s3://bucket/data"},
	}},
}

func namedCommand(specs []commandSpec, name string) *commandSpec {
	for i := range specs {
		if specs[i].name == name {
			return &specs[i]
		}
	}
	return nil
}

func (c *commandSpec) flagSet(x *options) *flag.FlagSet {
	f := flag.NewFlagSet(c.name, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.BoolVar(&x.json, "json", false, "Write one JSON envelope to stdout, including on failure")
	f.BoolVar(&x.help, "h", false, "Show help")
	f.BoolVar(&x.help, "help", false, "Show help")
	if c.flags != nil {
		c.flags(f, x)
	}
	return f
}

const placement = "Place all flags before <db>. Go flag parsing stops at the first positional argument."
const refSyntax = "<ref>: branch name or 64 hex commit digits. Use branch:<name> or commit:<hex> to disambiguate."
const cliDocs = "Docs: https://github.com/mayahiro/aether-go/blob/main/docs/ai/CLI.md#aetherctl"
const remoteEnv = `Remote authentication and environment settings
  S3 and HTTP bearer tokens require HTTPS by default. Use --allow-insecure-http
  only for local S3 or HTTP emulators. The flag is invalid for gs:// remotes.
  AETHER_REMOTE_TOKEN (HTTP bearer), AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
  AWS_SESSION_TOKEN (optional), AWS_ENDPOINT_URL, AWS_REGION (Cloudflare R2: AWS_REGION=auto).
  GCS: AETHER_GCS_TOKEN or ADC (GOOGLE_APPLICATION_CREDENTIALS, gcloud, Cloud Run metadata).
  STORAGE_EMULATOR_HOST selects an anonymous GCS emulator.`
const outputContract = `Exit codes: 0 success, 1 execution error, 2 invalid arguments, 3 verify boundary requirement failed.
--json writes one object to stdout and leaves stderr empty:
  {"ok":true,"result":...}
  {"ok":false,"error":{"kind":"...","message":"..."},"result":...}
error.kind and recovery:
  arguments: follow the command help          already_open: close the owning writer
  not_found: check the input path or branch   corrupt: verify a consistent backup
  corrupt_chunk: verify the chunk source      missing_chunk: fetch missing data
  ref_conflict: compare heads with sync status before retrying
  sync_outcome_unknown: check sync status and operation_id before retrying
  model_mismatch: use the indexed model       incomplete_closure: inspect missing_count/history_cut_count
  execution: inspect the message and correct the reported operation`

func writeExamples(w io.Writer, path string, c *commandSpec, jsonExample bool) {
	prefix := "  aetherctl " + path
	if c.example != "" {
		prefix += " " + c.example
	}
	fmt.Fprintln(w, prefix+" data.db")
	if jsonExample {
		fmt.Fprintln(w, prefix+" --json data.db")
	}
}

func writeCommands(w io.Writer, group string, specs []commandSpec) {
	for i := range specs {
		c := &specs[i]
		path := group + c.name
		if len(c.actions) > 0 {
			writeCommands(w, path+" ", c.actions)
		} else {
			fmt.Fprintf(w, "  %-16s [%s] %s\n", path, c.access, c.summary)
		}
	}
}

func helpText(x options) string {
	var b strings.Builder
	c := x.spec
	if c == nil {
		fmt.Fprintln(&b, "Usage: aetherctl <command> [action] [flags] <db>")
		fmt.Fprintln(&b, placement+"\n\nCommands")
		writeCommands(&b, "", commands)
		fmt.Fprintln(&b, "Read-only commands require a quiescent DB or consistent copy and preserve the DB and .derived. Writers take the exclusive DB lock. Only sync pull can create the input DB.")
		fmt.Fprintln(&b, "\nCommon flags: --json, -h, --help. Use aetherctl help <command> [action] for details.")
		fmt.Fprintln(&b, "\n"+outputContract+"\n\n"+refSyntax+"\n"+remoteEnv+"\n\nExamples")
		for i := range commands {
			c := &commands[i]
			if c.name == "sync" {
				for j := range c.actions {
					writeExamples(&b, c.name+" "+c.actions[j].name, &c.actions[j], false)
				}
			} else if c.actions == nil {
				writeExamples(&b, c.name, c, false)
			}
		}
		fmt.Fprintln(&b, "\n"+cliDocs)
		return b.String()
	}
	path := x.commandPath()
	if c.actions != nil {
		fmt.Fprintf(&b, "Usage: aetherctl %s <action> [flags] <db>\n%s\n%s\n", path, c.summary, placement)
		writeCommands(&b, path+" ", c.actions)
		fmt.Fprintf(&b, "Use aetherctl help %s <action> for flags and examples.\n%s\n", path, cliDocs)
		return b.String()
	}
	fmt.Fprintf(&b, "Usage: aetherctl %s [flags] <db>\n%s\nAccess: [%s]\n", path, c.summary, c.access)
	switch c.access {
	case readOnly:
		fmt.Fprintln(&b, "Use a quiescent DB or consistent copy. Both the DB and its .derived sidecar are preserved.")
	case writes:
		fmt.Fprintln(&b, "Requires an existing DB and takes its exclusive lock.")
	}
	fmt.Fprintln(&b, placement+"\n\nFlags")
	f := c.flagSet(&options{})
	f.VisitAll(func(v *flag.Flag) {
		kind, desc := flag.UnquoteUsage(v)
		if kind == "" {
			kind = "bool"
		}
		need := "optional"
		if slices.Contains(c.required, v.Name) {
			need = "required"
		}
		name := "--" + v.Name
		if v.Name == "h" {
			name = "-h"
		}
		fmt.Fprintf(&b, "  %s %s (%s, default %q)  %s\n", name, kind, need, v.DefValue, desc)
	})
	fmt.Fprintln(&b, "\nResult: "+c.result)
	if f.Lookup("at") != nil || f.Lookup("from") != nil {
		fmt.Fprintln(&b, refSyntax)
	}
	if x.cmd == "sync" {
		fmt.Fprintln(&b, remoteEnv)
	}
	fmt.Fprintln(&b, "\n"+outputContract+"\n\nExamples")
	writeExamples(&b, path, c, true)
	fmt.Fprintln(&b, "\n"+cliDocs)
	return b.String()
}
