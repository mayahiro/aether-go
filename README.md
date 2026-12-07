# AetherDB for Go

AetherDB is a single-file embedded database for byte keys and structured tables, written in pure Go using only the standard library (Go 1.26+). It supports persistent branches, historical snapshots, concurrent readers during updates, 3-way merges, compaction with history retention, remote CAS synchronization (HTTP and S3/Cloudflare R2), declarative secondary indexes, optional portable chunk indexes, and local columnar/FTS/vector search.

- **Japanese overview**: [README_ja.md](README_ja.md)
- **AI agent guides (English)**: [docs/ai/INDEX.md](docs/ai/INDEX.md) · [Implementation & Pitfalls](docs/ai/USAGE.md) · [CLI Reference](docs/ai/CLI.md)
- **Wire & schema specifications**: [Core Format v1](spec/FORMAT.md) · [Schema IR & Indexes](spec/SCHEMA.md) · [Search Formats](spec/SEARCH.md)

## Core KV, Branches, Diffs, and Merges

Open a database with `Open`, mutate in an `Update` callback, and read the current branch with `View`. Close snapshots obtained from `SnapshotAt` or `SnapshotAtContext`. Bytes borrowed from a snapshot are read-only and remain valid until that snapshot is closed.

- **Diffs**: `DiffCommits` and `DiffBranches` resolve both ends on one generation and yield keys in byte order. Inline values are returned directly; blob values return their 32-byte address and blob flag. Copy any borrowed bytes needed after the loop advances. Use `db.DiffCommitsContext(ctx, from, to)` or `db.DiffBranchesContext(ctx, from, to)` for cancellable iteration (a nil context yields `ErrInvalidQuery`, continuing after cancellation yields `ctx.Err()` once, and breaking releases the reader immediately).
- **Reverse scans**: Use `ReverseScan`, `ReverseScanSeq`, or `Collection.ReverseScan` for descending half-open ranges. Custom readers can implement `ReverseScanner` for streaming reverse iteration; other readers buffer the range. Generated queries accept `Desc()` for descending primary-key order.
- **Hashes**: `Hash32.String()` formats 64 lowercase hex digits. `ParseHash32` accepts 64 hex digits in either case (including the zero digest) and returns `ErrInvalidHash` otherwise.
- **Merges and branches**: `Merge(target, source)` records target then source as ordered parents. Use `WithFastForward()` to advance an ancestor directly or `WithResolver` to set a conflict policy; the default returns all conflicting keys in an owned `*MergeConflictError`. `DeleteBranch` removes a named branch other than `main`.

## Locking, Batching, and Durability

- **File ownership and locking**: One process owns a database file and serializes writes across its branches. On Linux, macOS, FreeBSD, OpenBSD, NetBSD, and DragonFly BSD, `Open` takes an exclusive OS lock; a second writer (including write CLIs) receives `ErrAlreadyOpen`. The lock persists while any snapshot still references the file.
- **Read-only access**: `OpenReadOnly`, `OpenReadOnlyContext`, and `OpenReadOnlyWithOptions` open existing files without locking or repairing them. Keep writers stopped or read a consistent copy until the handle, all snapshots, and all diffs close.
- **Group commit (`Batch`)**: `db.Batch(ctx, branch, fn)` combines concurrent writes on one branch (defaults: `MaxBatchSize = 128`, `MaxBatchDelay = 5ms`). Make callbacks idempotent because a peer callback error or panic triggers one individual retry (a single callback runs once). A callback that calls `runtime.Goexit()` discards its writes and terminates its goroutine. On `ErrCommitUnknown`, callers receive the same candidate hash and should reopen and inspect the branch head.
- **Durability**: `DurabilityFull` (default) synchronizes every commit. `Options{Durability: DurabilityNormal}` may lose local updates back to the last full sync on process crash or power loss; call `db.SyncToDisk(ctx)` at application checkpoints (`Close`, `Compact`, `FlushCache`, and local publication during remote sync also establish durable checkpoints).
- **Core Format v1**: New databases use Core Format v1 for both raw keys and typed tables. Earlier experimental files and remote commits use incompatible encodings; migrate by starting a new local file and remote store/prefix after reconciling pending remote updates. Compaction recovery assumes only trusted writers can rename entries in the database's parent directory.

## Compaction, Retention, and Release Snapshots

- **In-place compaction**: `Compact(ctx, RetentionPolicy{})` replaces the file while preserving full history of all current branches. Open snapshots and active diffs continue on the original file. Set `Options.AutoCompact.Enabled` to schedule compaction on growth (use named fields such as `Options{FS: fs, Clock: clock}`). Custom storage can implement `CompactFS`. `ErrCompactUnknown` requires closing and reopening the database.
- **Retention**: `KeepLastCommits` (counting each protected tip as 1) and `KeepDuration` (following parents within the window) retain their union. Local compaction preserves public branch tips, pending remote candidates, and the ancestry needed to resolve outstanding conflicts (`Tag 04`). The same flags apply to `aetherctl compact --keep-last N --keep-duration D`.
- **Non-destructive release export (`ExportSnapshot`)**: Use `db.ExportSnapshot(ctx, path, SnapshotExportOptions{Policy: RetentionPolicy{KeepLastCommits: 1}})` to publish a standalone `0600` database while the writer keeps its full history. `ExportSnapshot` **always excludes** pending CAS intents (`Tag 05`) and local conflict records (`Tag 04`) so unresolved writer conflicts never bloat release files. Set `Branches` to select specific branches (must include `main` when refs exist). On a quiescent source, `ReadOnlyDB.ExportSnapshot` and `aetherctl snapshot --out release.db --keep-last 1 data.db` run without a writer lock. A directory sync failure after rename returns `ErrCompactUnknown` for the output only; the source remains usable.

## Optional Chunk Index (`.cidx`) and Verification Modes

A verified database can include a portable chunk index sidecar, `<db>.cidx` ([wire format and vectors](spec/FORMAT.md#optional-chunk-index-sidecar-cidx)):

- **Publishing**: Use `SnapshotExportOptions{WriteChunkIndex: true}`, `aetherctl snapshot --with-index --out release.db data.db`, `db.WriteChunkIndex(ctx)`, `aetherctl index build <db>`, or `Options{PersistChunkIndex: true}` (updates `.cidx` on compaction and clean close; ordinary `Update` accumulates a small in-memory delta). If `ExportSnapshot` fails to publish `.cidx` after the DB is durable, it returns the confirmed `CompactStats` and an error matching `ErrChunkIndexPublish`; rebuild with `aetherctl index build`. `Open` with `PersistChunkIndex: true` fails immediately with `ErrChunkIndexUnsupported` if `Options.FS` does not support chunk indexes.
- **Choosing `VerifyLazy` vs `VerifyOnOpen`**:

| Workload | Recommended Open Mode | Rationale |
| --- | --- | --- |
| Trusted `(db, .cidx)` release queried via secondary indexes (`Limit(N)`) or primary-key point lookups | `VerifyLazy` (`Open` or `OpenReadOnlyWithOptions`) | Validates `.cidx`, first/last frames, management trees, and heads at open; checks chunks on first read and separators along visited paths, cutting startup latency and heap |
| Reader that immediately scans all rows on startup (e.g. building an in-memory cache) | `VerifyOnOpen` (default) | `VerifyOnOpen` verifies all chunks in parallel; `VerifyLazy` verifies each chunk serially on first touch and adds `.cidx` fetch time |
| Untrusted files, disaster recovery, or full graph/count audit | `VerifyOnOpen`, `db.Verify(ctx)`, `ro.Verify(ctx)`, or `aetherctl verify` | `VerifyLazy` assumes a verified producer and detects accidental corruption/truncation/mismatch; it does not prove unvisited subtree counts |

- Missing, stale, or unusable `.cidx` files automatically fall back to full recovery. Writable lazy opens require `DurabilityFull` (`DurabilityNormal` + `VerifyLazy` returns `ErrInvalidVerifyMode`). Use `aetherctl inspect --json <db>` to check `chunk_index.available` and `chunk_index.matches`.

## Typed Schemas, Secondary Indexes, and Unique Constraints

Use `tx.SetSchema` and `tx.Table(id)` to publish table rows and raw keys in one commit, `RecordBuilder` to encode values in field order, `snapshot.Table(id)` to read borrowed rows, `DiffTableCommits` / `DiffTableBranches` to diff blob-backed rows, and `WithRowResolver` for row-level merge conflicts. Append nullable fields to evolve schemas.

- **Code generation and query fusion**: `aether-gen` generates typed accessors, migrations, diffs, transaction point reads, owned `Copy()` views, and snapshot queries (`0644` outputs and `schema.lock.json`). The optional `aether-fuse` `-toolexec` compiler wrapper fuses eligible queries and enforces static full-scan, mutation-during-scan, reentrant-write, and search-field checks. See [spec/SCHEMA.md](spec/SCHEMA.md).
- **Declarative secondary indexes**: Declare ordered multi-column and `UNIQUE` indexes in the schema for range scans, `.After(cursor)` pagination, and unique lookups. Upgrade all readers, writers, CLIs, and remote validators **before** building the first index (earlier runtimes cannot safely recover indexed history). Audit every branch head with `aetherctl verify --verify-indexes <db>`.
- **Sync and size tradeoff**: Secondary indexes share the `TableRoot` Prolly Tree. Time-series / append-mostly keys (such as `published_at DESC`) touch few leaves per update, whereas **scattered keys (UUIDs, external IDs, URLs, hashes) rewrite a separate leaf per changed row**, multiplying daily push/pull chunk requests and snapshot size. Limit scattered indexes to columns that genuinely need indexed lookups or `UNIQUE` constraints.
- **`UNIQUE` violations and swapping values**: `WriteCollection.Put` (and generated `Put<T>`) as well as `aether.EnsureIndexes`, `RegisterSchemaWithIndexes`, `MigrateSchemaWithIndexes`, and generated `RegisterSchema` / `MigrateSchema` return `*aether.UniqueViolationError` (wrapping `ErrUniqueViolation` for `errors.Is`) with `TableID`, `IndexID`, and caller-owned `Key` / `ExistingKey` slices (`Error()` and `json.Marshal` omit both keys). Uniqueness is enforced immediately on each write rather than deferred to commit: to swap a unique value between two rows in one `Update`, `Delete` the moving row(s) first and then `Put`.

## Remote Sync (`httpcas` / `s3remote`) and Conflicts

`Push`, `Pull`, and `Sync` synchronize branch history with a `Remote`. Any commit returned by `Remote.GetRef` must have a complete, immutable closure in that store (all ancestor commits, schemas, trees, and blobs).

- **Built-in remotes**: `httpcas` provides an HTTP CAS client and handler. `s3remote` signs S3 and Cloudflare R2 requests with static credentials or a refresh callback; configure R2 with signing region `auto`. Grant list/read/write on `chunks/` and `refs/` under the prefix and retain referenced chunks for the lifetime of their history. Optional `hints/` objects accelerate long pulls and degrade cleanly if absent or denied.
- **Transfer modes and concurrency**: Full fetch is the default; `SyncOptions{Mode: SyncPartial}` enables lazy reads (reopen with `Options.Remote` to continue fetching, or persist cached reads with `FlushCache` / clean `Close`). Default chunk concurrency is 16 (`SyncOptions.Concurrency` / `--concurrency`; `1` is serial; `s3remote.Config.HeadConcurrency` tunes S3 probes and publication reads). When updating a trimmed release copy, pass `PreserveHistoryBoundaries: true` (`aetherctl sync pull --preserve-history-boundaries`) to keep retention cuts (`ErrHistoryBoundary` if a merge needs an ancestor beyond a cut).
- **Multi-writer efficiency and conflicts**: Single-parent linear fast-forward `Push` runs in `O(new commits)`. Divergent merges skip remote-known ancestors and prune unchanged subtrees/blobs against the remote head and boundary ancestors. Still, prefer pulling before writing in multi-writer setups to avoid unnecessary merge commits and unique conflicts. Inspect retained conflicts with `DB.Conflicts` and resolve explicitly with `ResolveConflict`. `DB.Merge` alone does not remove `Tag 04` records; subsequent `Pull`, `Push`, `Sync`, or `ResolveConflict` calls automatically prune a conflict once **both `LocalHead` and `RemoteHead`** are ancestors of the branch head. Retry `ErrSyncOutcomeUnknown` with the same remote identity and branch.

## Analytics and Search

Use `QueryTarget{Branch: "main"}` or `QueryTarget{Commit: hash}` with `Aggregate`, `ProjectColumnar`, `SearchFTS`, `SearchVector`, and `HybridQuery` for exact grouped aggregates, Japanese BM25 full-text search, local AEMB embeddings, and HNSW vector search. Configure definitions via `Options.SearchDefinitions` / `Options.Models`, `RegisterSearchDefinition`, or per-query arguments. Rebuildable indexes are cached in `<path>.derived` (custom backends can implement `DerivedFS`; `DB.DerivedEntries` inspects open sidecar entries). See [spec/SEARCH.md](spec/SEARCH.md).

## CLI Tools (`aetherctl`, `aether-gen`, `aether-fuse`)

Use `aetherctl <command> [action] [flags] <db>` for `inspect`, `verify`, `branches`, `log`, `diff`, `export`, `snapshot`, `compact`, `index build/clean`, `derived rebuild/clean`, and `sync status/push/pull`.

- **Place all flags before `<db>`** and pass HTTP/S3 credentials only through environment variables (`AETHER_REMOTE_TOKEN`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`, `AWS_REGION`).
- Run read-only diagnostics on a quiescent DB or consistent copy; they preserve the DB, `.derived`, and `.cidx` (including uncommitted tails). Whole-file `derived clean` succeeds even when `.derived` is absent; table-scoped cleanup requires `--definition` when the selected commit contains unidentified indexes.
- `verify --strict` requires `missing_count == 0` while allowing retention cuts; `verify --no-history-cut` requires `history_cut_count == 0`. Combine both (`aetherctl verify --strict --no-history-cut --json data.db`) to require full local closure and uncut history.
- Exit codes: `0` success, `1` execution error, `2` invalid arguments, `3` failed `verify` requirement (`error.kind = "incomplete_closure"`, both counts, and boundaries on stdout). With `--json`, stdout emits one JSON envelope and stderr stays empty.
- Run `aetherctl help`, `aether-gen --help`, `aether-fuse --help`, or see the complete [AI CLI Reference](docs/ai/CLI.md).
