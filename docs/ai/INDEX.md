# AetherDB for Go — AI Agent Reference Index

This directory contains terse, prescriptive English documentation intended for coding agents working with `github.com/mayahiro/aether-go`. Follow these rules before writing application code, editing schemas, or invoking CLIs.

## Document Map

| File | Read When | Contents |
| --- | --- | --- |
| [USAGE.md](USAGE.md) | Writing Go code, designing schemas/indexes, configuring sync, choosing open/verify modes, or deploying to low-memory/serverless environments | Decision matrices, structural performance tradeoffs, error handling, lifetime/concurrency/durability invariants, and anti-patterns |
| [CLI.md](CLI.md) | Running `aetherctl`, `aether-gen`, or `aether-fuse` in scripts, CI, or maintenance workflows | Exact argument order, JSON envelope contract, exit codes, recovery actions, copy-paste workflows, and common CLI pitfalls |
| [../../spec/FORMAT.md](../../spec/FORMAT.md) | Implementing or verifying binary compatibility | Core Format v1, Record Spec v1, secondary index encoding, local metadata tags (`01`–`05`), Chunk Index v1 (`.cidx`), and conformance vectors |
| [../../spec/SCHEMA.md](../../spec/SCHEMA.md) | Editing `.aether.schema.json`, `schema.lock.json`, or `aether-gen` / `aether-fuse` integration | Schema IR v1, evolution rules, secondary index declarations, and compiler fusion rules |
| [../../spec/SEARCH.md](../../spec/SEARCH.md) | Configuring columnar projections, Japanese FTS, static AEMB embeddings, or HNSW vector search | Derived sidecar (`.derived`) formats, search definition JSON, and ranking semantics |

## High-Priority Guardrails (Do Not Violate)

1. **Do not add high-cardinality / scattered secondary indexes casually**: Every secondary index on a scattered key (UUID, external ID, URL, hash) mutates a separate Prolly Tree leaf per changed row, amplifying daily sync chunk requests and release file size. Keep scattered indexes strictly to keys that actually need indexed lookup or `UNIQUE` enforcement. See [USAGE.md#secondary-indexes-and-sync-amplification](USAGE.md#secondary-indexes-and-sync-amplification).
2. **Do not swap unique keys in place inside one transaction**: Unique constraints are checked immediately on each `Put`, not deferred to commit. To swap unique values between two rows in one `Update`, `Delete` the moving row(s) first, then `Put`. Inspect collisions with `errors.As(err, &uerr)` for `*aether.UniqueViolationError`. See [USAGE.md#unique-constraints-and-key-swaps](USAGE.md#unique-constraints-and-key-swaps).
3. **Do not blindly enable `VerifyLazy` for full-scan startup readers**: `VerifyLazy` + `.cidx` drastically cuts startup latency and Go heap for point lookups and secondary-index `Limit(N)` readers, but a reader that immediately scans every row to build an in-memory cache pays serial per-chunk BLAKE3 verification plus `.cidx` transfer overhead. Use `VerifyOnOpen` (parallel recovery) or call `Verify(ctx)` explicitly when full scans are required. See [USAGE.md#verifylazy-vs-verifyonopen-and-cidx](USAGE.md#verifylazy-vs-verifyonopen-and-cidx).
4. **Never open untrusted databases with `VerifyLazy` or combine `VerifyLazy` with `DurabilityNormal`**: `VerifyLazy` assumes a verified producer created the `(db, .cidx)` pair. Writable `Open` with `DurabilityNormal` + `VerifyLazy` fails with `ErrInvalidVerifyMode`. Use `VerifyOnOpen`, `Verify(ctx)`, or `aetherctl verify` for untrusted inputs.
5. **Use `ExportSnapshot` for release artifacts, not in-place `Compact` on writers**: `ExportSnapshot` writes a standalone `0600` database without touching writer history, omits pending CAS intents (`Tag 05`) and local conflict records (`Tag 04`), and optionally writes `.cidx`. See [USAGE.md#multi-writer-sync-conflicts-and-release-snapshots](USAGE.md#multi-writer-sync-conflicts-and-release-snapshots).
6. **Upgrade all runtimes before adding the first secondary index**: Older runtimes cannot safely recover databases or retained history containing secondary-index tags (`0x02`/`0x03`). Removed index IDs are permanently retired and must never be reused.
7. **Place all `aetherctl` flags before `<db>`**: Go's `flag` package stops parsing at the first positional argument. Always pass credentials through environment variables only (`AWS_REGION=auto` for Cloudflare R2). See [CLI.md#aetherctl](CLI.md#aetherctl).
8. **Never retain borrowed bytes after `Snapshot.Close()` or mutate a transaction during its own scan**: Copy borrowed slices before releasing the snapshot or advancing diff loops; collect keys or call `Copy()` on generated views before mutating.
