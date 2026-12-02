# AetherDB for Go

AetherDB is a single-file embedded database for byte keys and values. It supports persistent branches, reads at earlier commits and concurrent snapshots during updates.

Open a file with `Open`, make changes in an `Update` callback and read the current branch with `View`. Close snapshots obtained from `SnapshotAt`. Bytes borrowed from a snapshot are read-only and remain valid until that snapshot is closed.

Compare versions with `DiffCommits` or `DiffBranches`. Each iteration resolves both ends together and reports keys in byte order. Inline values are returned directly, and a blob value is represented by its 32-byte address and blob flag. Copy any borrowed bytes needed after the loop advances.

`Merge(target, source)` records target and source as ordered parents. Use `WithFastForward()` to advance an ancestor directly or `WithResolver` to choose a conflict policy. The default returns all conflicting keys in an owned `*MergeConflictError`. `DeleteBranch` removes a named branch other than `main`.

`Compact(ctx, RetentionPolicy{})` replaces the file and preserves the full history of every current branch. Open snapshots and active diffs finish on their original file. After replacement, a new snapshot can open only commits present in the retained history. Set `Options.AutoCompact.Enabled` to schedule replacement on growth. When upgrading older positional options, use field names such as `Options{FS: fs, Clock: clock}`. Custom storage can implement `CompactFS` to support replacement. An uncertain replacement returns `ErrCompactUnknown` and requires closing and reopening the database.

Create a typed database with `Options{FormatVersion: 2}`. Existing files keep their format. Call `db.UpgradeFormat(ctx)` to move a format-one file to format two. The operation preserves old commit addresses and requires the same filesystem replacement support as compaction. Older readers reject upgraded files. Custom implementations of `Snapshot` and `WriteTx` must implement the added schema and table methods.

Use `tx.SetSchema` and `tx.Table(id)` in an update to publish row and byte-key changes together. A `RecordBuilder` holds values in field order. Read borrowed rows with `snapshot.Table(id)`. The typed accessors report whether a value is present. Append nullable fields to evolve existing rows. Public diffs compare the raw key space. Row conflicts use `WithRowResolver`.

`Push`, `Pull` and `Sync` exchange branch history with a `Remote`. The `httpcas` package supplies a client and an HTTP handler for a durable store. The `s3remote` package signs S3 and Cloudflare R2 requests with static credentials or a refresh callback. Bucket access requires listing the bucket and reading and writing the objects under the chosen prefix. Keep referenced chunk objects immutable and retain them for the lifetime of their history. Configure R2 with signing region `auto`.

Full fetch is the default. For a partial fetch, use `SyncOptions{Mode: SyncPartial}`. Reopen with `Options.Remote` to continue lazy reads, or read the materialized portion offline. `FlushCache` and a successful database close make completed reads durable. Use `Conflicts` and `ResolveConflict` to inspect and merge retained tips. Retry an unknown publication with the same remote identity and branch. Positive count and duration retention limits return `ErrRetentionUnsupported` in both file formats.

Use `QueryTarget{Branch: "main"}` or `QueryTarget{Commit: hash}` with `Aggregate`, `ProjectColumnar`, `SearchFTS`, `SearchVector` and `HybridQuery`. Format-two tables support exact grouped aggregates, Japanese BM25, local AEMB embeddings and vector search. Configure `Options.SearchDefinitions` and `Options.Models` on each open, call `RegisterSearchDefinition`, or pass a query-specific definition. Results own their keys and identify the evaluated commit. A rebuildable `<path>.derived` file caches indexes locally. Custom filesystems can implement `DerivedFS` to persist these indexes. [Search formats and conformance fixtures](spec/SEARCH.md)

Generate typed row accessors, schema migrations and snapshot queries with `aether-gen`. The optional `aether-fuse` Go compiler wrapper specializes queries and checks full scans, indexed fields and transaction use. [Schema IR and generation](spec/SCHEMA.md)

Use `aetherctl <command> [action] [flags] <db>` for inspect, verify, branches, log, diff, export, compact, derived rebuild/clean and sync status/push/pull. Run diagnostics on a quiescent database or a consistent copy. Read-only commands preserve both files, including uncommitted tails. Whole-file `derived clean` succeeds when an existing database has no sidecar. Table-scoped cleanup recognizes column projections from the selected commit's schema and requires `--definition` when that commit contains unidentified indexes. Use `--json` for structured results. Exit codes are 0 for success, 1 for execution errors, 2 for invalid arguments and 3 for declared boundaries in strict verification. HTTP tokens and S3 signing credentials are read from the environment.

The module requires Go 1.26 or later and uses the standard library. One process owns a database file and serializes writes across its branches. The portable byte layout and conformance fixtures are described in the [Core Format](spec/FORMAT.md). A [Japanese overview](README_ja.md) is also available.
