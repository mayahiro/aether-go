# AetherDB for Go

AetherDB is a single-file embedded database for byte keys and values. It supports persistent branches, reads at earlier commits and concurrent snapshots during updates.

Open a file with `Open`, make changes in an `Update` callback and read the current branch with `View`. Close snapshots obtained from `SnapshotAt`. Bytes borrowed from a snapshot are read-only and remain valid until that snapshot is closed.

Compare versions with `DiffCommits` or `DiffBranches`. Each iteration resolves both ends together and reports keys in byte order. Inline values are returned directly, and a blob value is represented by its 32-byte address and blob flag. Copy any borrowed bytes needed after the loop advances.

`Merge(target, source)` records target and source as ordered parents. Use `WithFastForward()` to advance an ancestor directly or `WithResolver` to choose a conflict policy. The default returns all conflicting keys in an owned `*MergeConflictError`. `DeleteBranch` removes a named branch other than `main`.

`Compact(ctx, RetentionPolicy{})` replaces the file and preserves the full history of every current branch. Open snapshots and active diffs finish on their original file. After replacement, a new snapshot can open only commits present in the retained history. Set `Options.AutoCompact.Enabled` to schedule replacement on growth. When upgrading older positional options, use field names such as `Options{FS: fs, Clock: clock}`. Custom storage can implement `CompactFS` to support replacement. An uncertain replacement returns `ErrCompactUnknown` and requires closing and reopening the database.

The module requires Go 1.26 or later and uses the standard library. One process owns a database file and serializes writes across its branches. The portable byte layout and conformance fixtures are described in the [Core Format](spec/FORMAT.md). A [Japanese overview](README_ja.md) is also available.
