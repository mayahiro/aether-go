# AetherDB for Go

AetherDB is a single-file embedded database for byte keys and values. It supports persistent branches, reads at earlier commits and concurrent snapshots during updates.

Open a file with `Open`, make changes in an `Update` callback and read the current branch with `View`. Close snapshots obtained from `SnapshotAt`. Bytes borrowed from a snapshot are read-only and remain valid until that snapshot is closed.

The module requires Go 1.26 or later and uses the standard library. One process owns a database file and serializes writes across its branches. The portable byte layout and conformance fixtures are described in the [Core Format](spec/FORMAT.md). A [Japanese overview](README_ja.md) is also available.
