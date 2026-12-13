# AetherDB for Go — AI CLI Reference

Prescriptive usage reference for the three Go binaries in `github.com/mayahiro/aether-go/cmd`:
- [`aetherctl`](#aetherctl) — database inspection, verification, snapshots, compaction, index management, and remote CAS sync
- [`aether-gen`](#aether-gen) — typed schema bindings, migrations, secondary indexes, and lockfile verification
- [`aether-fuse`](#aether-fuse) — Go compiler `-toolexec` wrapper for query specialization and static safety checks

For Go API design tradeoffs and anti-patterns, read [USAGE.md](USAGE.md). For the directory index, read [INDEX.md](INDEX.md).

---

## `aetherctl`

### Global Syntax and Mandatory Rules

```sh
aetherctl <command> [action] [flags] <db>
```

1. **All flags MUST appear before `<db>`**: Go's `flag` package stops parsing at the first positional argument. Putting `--json` or `--strict` after `<db>` causes an argument error (exit `2`) or unexpected parsing. Values of value-taking flags (such as `--branch -h` or `--out -h`) and positional paths after `--` (such as `verify --json -- --help`) are treated as data rather than help flags. Running `aetherctl` with no arguments exits `2`; pass `help`, `-h`, or `--help` for exit `0` help.
2. **Always pass `--json` in automation**: stdout receives exactly one JSON object and stderr stays empty (including on errors and exit code `3`).
   - Success: `{"ok":true,"result":...}`
   - Error: `{"ok":false,"error":{"kind":"...","message":"..."},"result":...}`
3. **Respect lock modes**:
   - `[read-only, no lock]`: run only on a quiescent DB or a consistent copy; preserves DB, `.derived`, and `.cidx` (including uncommitted tails).
   - `[writes, locks db]`: requires an existing DB and takes its exclusive OS writer lock (`already_open` if a writer holds it).
   - `[writes, locks db, may create db]`: only `sync pull` can create a missing `<db>` (after validating the remote).
4. **Credentials come from environment variables or ADC only** (never pass tokens or keys in flags or URLs; env vars are resolved strictly per remote scheme):
   - HTTP CAS (`https://...`): `AETHER_REMOTE_TOKEN` (Bearer token). Sending `AETHER_REMOTE_TOKEN` over plaintext `http://` is rejected before any network request unless `--allow-insecure-http` is passed for a local emulator (unauthenticated `http://` remains allowed).
   - S3 / Cloudflare R2 (`s3://bucket/prefix`): `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` (optional), `AWS_ENDPOINT_URL`, `AWS_REGION` (**Cloudflare R2 requires `AWS_REGION=auto`**). Endpoints require `https://` by default; pass `--allow-insecure-http` only for plaintext local S3 emulators.
   - Google Cloud Storage (`gs://bucket/prefix`): `AETHER_GCS_TOKEN` (static Bearer token), or standard ADC (`GOOGLE_APPLICATION_CREDENTIALS`, local `gcloud` ADC, Cloud Run/GCE metadata server). `STORAGE_EMULATOR_HOST` selects an anonymous GCS emulator when `--endpoint` is omitted. `gs://` never reads `AWS_*` variables, rejects `--region` and `--allow-insecure-http` (exit `2`), and `s3://` never reads `AETHER_GCS_TOKEN`.
5. **Reference syntax (`<ref>`)**: branch name or 64-char hex commit digest. Use `branch:<name>` or `commit:<hex>` when ambiguous.

### Exit Codes and Mechanical Recovery (`--json`)

| Exit Code | Meaning | Action |
| ---: | --- | --- |
| `0` | Success (or help printed) | Parse `result` |
| `1` | Execution / I/O / storage / remote error | Branch on `error.kind` below |
| `2` | Invalid arguments or flag placement | Fix command syntax; run `aetherctl help <command> [action]` |
| `3` | `verify` boundary requirement failed (`--strict` / `--no-history-cut`) | Inspect `result.missing_count`, `result.history_cut_count`, and `result.boundaries` |

| `error.kind` | Meaning & Recovery |
| --- | --- |
| `arguments` | Invalid flags, missing required flag, or flag placed after `<db>` |
| `already_open` | Another writer process holds the exclusive DB lock (including `--out` in `snapshot` or `export`); stop it or copy the DB for read-only commands |
| `not_found` | Input DB or referenced path/branch/commit does not exist |
| `corrupt` | Physical DB corruption or invalid record/index structure; verify against a clean backup |
| `corrupt_chunk` | Invalid chunk bytes or dependency mismatch from remote/storage |
| `missing_chunk` | Required local chunk is absent (partial DB); run `sync pull` without `--partial` or inspect boundaries |
| `ref_conflict` | Remote branch head moved or diverged; inspect with `sync status` before retrying |
| `sync_outcome_unknown` | Remote CAS result ambiguous; inspect `sync status` (including `pending_cas` even if the local branch is absent) and retry with `sync push` (not `sync pull`, which is observation-only) using the same remote and branch |
| `model_mismatch` | Embedding model differs from the derived index; pass the matching `--model` or rebuild |
| `incomplete_closure` | `verify` exit `3`; check `missing_count` and `history_cut_count` |
| `execution` | General runtime error; inspect `error.message` |

### Command Quick Reference

| Command | Access | Key Flags | Primary Output Fields |
| --- | --- | --- | --- |
| `inspect` | `[read-only, no lock]` | `--table`, `--at`, `--definition` | `format`, `flags`, `generation`, `slots`, `branch_count`, `committed_bytes`, `uncommitted_tail`, `chunk_kinds`, `dead_ratio`, `local_only`, `derived`, `chunk_index` |
| `verify` | `[read-only, no lock]` | `--strict`, `--no-history-cut`, `--verify-indexes` | `generation`, `boundaries`, `missing_count`, `history_cut_count`, optional `indexes_verified` |
| `branches` | `[read-only, no lock]` | — | array of `name`, `commit`, `timestamp_ns` |
| `log` | `[read-only, no lock]` | `--branch`, `--limit` | array of `commit`, `parents`, `timestamp_ns`, `root`, `table_root`, `schema` |
| `diff` | `[read-only, no lock]` | `--from` (req), `--to` (req), `--table`, `--limit` | array of `key` (Base64), `op`, `old`, `new` |
| `export` | `[read-only, no lock]` | `--table` (req), `--out` (req), `--at` | `rows`, `commit` (writes `0600` JSONL to an unlocked `--out`, distinct from DB/`.derived`/`.lock`/`.cidx`) |
| `snapshot` | `[read-only, no lock]` | `--out` (req), `--keep-last`, `--keep-duration`, `--keep-all`, `--branch` (repeatable), `--with-index` | `out`, `branches`, `before_bytes`, `after_bytes`, `reclaimed_bytes`, `live_chunks`, `duration_ns`, optional `chunk_index_bytes` (requires unlocked `--out`) |
| `compact` | `[writes, locks db]` | `--keep-last`, `--keep-duration`, `--keep-all` | `before_bytes`, `after_bytes`, `reclaimed_bytes`, `live_chunks`, `duration_ns` |
| `index build` | `[writes, locks db]` | — | `generation`, `entries`, `bytes` |
| `index clean` | `[writes, locks db]` | — | `removed` |
| `derived rebuild` | `[writes, locks db]` | `--table` (req), `--at`, `--kind` (`all\|columnar\|fts\|vector`), `--definition` (req unless `columnar`), `--model` | `table`, `commit` |
| `derived clean` | `[writes, locks db]` | `--table`, `--at`, `--definition` | `table` (omit `--table` to remove whole `.derived`; succeeds if absent) |
| `sync status` | `[read-only, no lock]` | `--remote` (req: `https://`, `s3://`, or `gs://`), `--branch`, `--endpoint`, `--region` (`s3://` only), `--allow-insecure-http` (S3/HTTP local emulators only) | `local_head` (`null` if local branch absent while remote/pending exists), `remote_head`, `ahead`, `behind`, `boundaries`, `pending_cas`, optional `reason` |
| `sync push` | `[writes, locks db]` | `--remote` (req), `--branch`, `--endpoint`, `--region` (`s3://` only), `--concurrency`, `--allow-insecure-http` (S3/HTTP local emulators only) | `branch`, `local_head`, `operation_id` |
| `sync pull` | `[writes, locks db, may create db]` | `--remote` (req), `--branch`, `--endpoint`, `--region` (`s3://` only), `--concurrency`, `--preserve-history-boundaries`, `--partial`, `--allow-insecure-http` (S3/HTTP local emulators only) | `branch`, `local_head`, `operation_id` (observes pending CAS without resending) |

### Interpreting `inspect` -> `chunk_index`

| `chunk_index` JSON | Meaning |
| --- | --- |
| `{"available":false,"matches":false}` | No `<db>.cidx` file exists |
| `{"available":true,"matches":false}` | Path exists but is unreadable, a symlink/non-regular file/same inode as DB, unknown format, or has a corrupt header |
| `{"available":true,"matches":false,"generation":G,"entries":N,"bytes":B}` | Valid `AETHERIX` v1 header, but stale generation, wrong size/table/anchors, or failed management-tree check (`VerifyLazy` will fall back to full recovery) |
| `{"available":true,"matches":true,"generation":G,"entries":N,"bytes":B}` | Matches the observed DB generation and passes the exact checks required for `VerifyLazy` |

### Standard `aetherctl` Workflows

```sh
# 1. Create a 1-commit release snapshot with a portable .cidx (writer DB stays untouched)
aetherctl snapshot --out release.db --keep-last 1 --branch main --with-index --json data.db

# 2. Verify a release DB (local closure + secondary indexes) and check .cidx alignment
aetherctl verify --strict --verify-indexes --json release.db
aetherctl inspect --json release.db

# 3. Rebuild or remove .cidx if index publication failed or DB advanced
aetherctl index build --json release.db
aetherctl index clean --json release.db

# 4. Require both complete local closure and full uncut history (e.g. backup audit)
aetherctl verify --strict --no-history-cut --verify-indexes --json data.db

# 5. Incremental pull onto a trimmed release DB without re-downloading old history (Cloudflare R2)
AWS_REGION=auto AWS_ENDPOINT_URL=https://<account>.r2.cloudflarestorage.com \
  aetherctl sync pull --remote s3://my-bucket/prefix --preserve-history-boundaries --json release.db

# 6. Compare local and remote heads before pushing (S3 / R2)
aetherctl sync status --remote s3://my-bucket/prefix --json data.db
aetherctl sync push --remote s3://my-bucket/prefix --concurrency 16 --json data.db

# 7. Sync with Google Cloud Storage (uses ADC or AETHER_GCS_TOKEN; set STORAGE_EMULATOR_HOST for a local emulator)
aetherctl sync status --remote gs://my-bucket/prefix --json data.db
aetherctl sync pull --remote gs://my-bucket/prefix --preserve-history-boundaries --json release.db
```

### Common `aetherctl` Pitfalls

- Passing `--region` or `--allow-insecure-http` with a `gs://` remote -> exit `2` (`--region` is `s3://`-only; `--allow-insecure-http` is invalid for `gs://`).
- Passing a plaintext `http://` `--endpoint` with a `gs://` remote -> rejected (Bearer auth requires `https://`; omit `--endpoint` and set `STORAGE_EMULATOR_HOST` for an anonymous local emulator).
- Passing `http://` with `AETHER_REMOTE_TOKEN` or an `http://` S3 endpoint without `--allow-insecure-http` -> rejected before any network request.
- Passing `--out` in `snapshot` or `export` that targets an active writer's locked DB -> exit `1` (`already_open`), target file left untouched.
- Passing `--partial` to `sync push` or `sync status` -> exit `2` (`--partial` is `sync pull`-only).
- Passing `--preserve-history-boundaries` to `sync push` or `sync status` -> exit `2` (`sync pull`-only).
- Passing `--keep-all` together with `--keep-last` or `--keep-duration` -> exit `2`.
- Passing `--out` that resolves to `<db>`, `<db>.derived`, `<db>.lock`, or `<db>.cidx` (via symlink, hard link, or case-insensitive alias) -> rejected.
- Omitting `"main"` when specifying `--branch` on a DB with committed refs -> rejected.
- Passing `--at` or `--definition` to `derived clean` without `--table` -> exit `2`.

---

## `aether-gen`

### Syntax and Flags

```sh
aether-gen --in <schema.json> --out <store_aether.go> [--lock <schema.lock.json>] [--ir <schema.ir.json>] [--check] [--allow-search-change]
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `--in` | required | Input schema JSON |
| `--out` | required | Generated Go bindings file (mode `0644`) |
| `--lock` | `<dir of --in>/schema.lock.json` | Physical schema & index history lockfile (mode `0644`) |
| `--ir` | optional | Canonical language-independent schema IR JSON (mode `0644`) |
| `--check` | `false` | Read-only CI check; exits `1` if generated files are stale or incompatible |
| `--allow-search-change` | `false` | Permit incompatible search definition changes (rebuild `.derived` indexes afterward) |

Exit codes: `0` success/help, `1` input/compatibility/stale-file error, `2` invalid arguments.

### Standard Workflows and Rules

```sh
# Regenerate bindings and lockfile
aether-gen --in orders.aether.schema.json --out store_aether.go

# CI drift check (does not write files)
aether-gen --in orders.aether.schema.json --out store_aether.go --check
```

- Always commit the generated Go file and `schema.lock.json` together. You may ignore the adjacent `.guard` lock file in version control. All configured paths (`--in`, `--out`, `--lock`, `<lock>.guard`, and optional `--ir`) must resolve to distinct targets, including uncreated symlink or case-insensitive directory aliases.
- Start `schema_version` at `1` and increment by `1` per compatible physical evolution (add table, append nullable field, deprecate field). Index-only changes keep `schema_version` unchanged.
- Field IDs must be contiguous zero-based integers (`0..N-1`); table IDs are nonzero `uint32`; index IDs are `1..65535` and permanently retired on removal.
- Physical field types: `bool`, `int64`, `uint64`, `float64`, `timestamp_ns`, `bytes`, `string`, `hash32`.
- `Key` and `Copy` are reserved field names. Use `"go_name"` / `"go_plural"` to pin Go identifiers if needed.
- Generated call sites: `RegisterSchema(tx)`, `MigrateSchema(ctx, db, branch)`, `Put<T>`, `Delete<T>`, `Get<T>`, `Get<T>Tx`, `<T>View.Copy()`, `<Plural>(snap)`, `<Plural>Tx(tx)`, `Diff<Plural>`, `Diff<Plural>Branches`; with secondary indexes also `<Plural>By<Index>`, `Get<T>By<UniqueIndex>`, and `PruneIndexes(ctx, db, branch)`.

---

## `aether-fuse`

### Syntax and Usage

`aether-fuse` is an optional Go compiler `-toolexec` wrapper that fuses eligible generated queries (`Where` -> `FusedWhere`, `Iter`/`Count`/`Sum`/`Avg`/`Min`/`Max`/`Search` -> `Fused*`) and enforces static query/transaction safety checks at build time (including through single-assignment local method values such as `rows := Orders(s).Iter` or `finish := db.Close`).

```sh
# Build and test with query fusion + static checks
go build -toolexec=aether-fuse ./...
go test -race -toolexec=aether-fuse ./...

# Inspect transformed source on stderr (use -a to bypass Go build cache)
AETHER_FUSE_DUMP=1 go build -a -toolexec=aether-fuse ./...
go build -a -toolexec="aether-fuse -aether-fuse-dump" ./...
```

Exit codes: `0` success/help, `1` static check or launch failure, `2` missing tool (otherwise passes through the child Go tool's exit code).

### Fixing Static Check Diagnostics

| Diagnostic | Required Code Fix |
| --- | --- |
| Full table scan | Add `.Filter(<T>PrimaryKey.EQ/GE/GT/LE/LT(...))` (chained or accumulated via unconditional reassignments in the same block), or explicitly opt in with `.AllowFullScan()`. Conditional or loop-carried constraints do not establish a bound. Transaction aggregates (`Count`/`Sum`/`Min`/`Max`/`Avg`) also require a key bound or `AllowFullScan()` |
| Mutation during scan | Do not call `Put`, `Delete`, `SetSchema`, or generated `Put<T>`, `Delete<T>`, `RegisterSchema` on the scanned transaction inside its scan loop or callback. Collect keys or `<T>View.Copy()` values first, then mutate after the scan completes |
| Reentrant DB write | Finish the `Update`/`Batch` callback before calling `Update`, `Batch`, `SyncToDisk`, or `Close` on the same `*DB` |
| Search fields / vector dimensions | Pass only indexed fields to `MatchFTS` / `NearVector`, and match vector literal/array lengths to the schema dimension. Do not combine ranked `MatchFTS` / `NearVector` with `Desc()` |
