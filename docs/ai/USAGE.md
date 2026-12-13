# AetherDB for Go — AI Implementation & Operations Guide

Prescriptive reference for writing correct, fast, low-memory Go code with `github.com/mayahiro/aether-go`. Read [INDEX.md](INDEX.md) for the directory map and [CLI.md](CLI.md) for `aetherctl`, `aether-gen`, and `aether-fuse`.

---

## Secondary Indexes and Sync Amplification

Secondary index entries (`Tag 0x02`) and definitions (`Tag 0x03`) live in the same content-addressed Prolly Tree (`TableRoot`) as table rows (`Tag 0x01`). Because Prolly Trees chunk keys by sorted byte order, index key distribution directly controls write and remote-sync amplification.

| Index Key Pattern | Prolly Tree Behavior on Incremental Updates | Sync & File Size Cost | Recommendation |
| --- | --- | --- | --- |
| Monotonic / time-series suffix (e.g. `published_at DESC`, `(category_id, created_at DESC)`) | New rows cluster near the end of a few leaves | Low extra chunk churn per sync | Good default for feed/list pagination (`Limit(N)` + `.After(cursor)`) |
| Scattered / high-cardinality (e.g. UUID, external slug, URL, hash) | Each inserted or updated row rewrites a different leaf and its path to the root | High: each scattered index measurably multiplies push/pull chunk requests and snapshot size | Add only when online indexed point lookup or `UNIQUE` enforcement is truly required |

### Rules

- **Do not add speculative scattered indexes**: If a low-frequency batch job can scan the table or check duplicates in memory, do not pay permanent sync and storage amplification on every daily push/pull.
- **Avoid secondary indexes that duplicate the primary key**: Primary-key lookups (`Get<T>`), prefix/range scans, and `Desc()` already operate directly on `0x01` rows.
- **Keep `aether-gen` rollout order strict**:
  1. Deploy updated binaries (all readers, writers, CLIs, and remote validators) that support secondary indexes **before** introducing the first index in any database. Earlier runtimes cannot safely recover indexed history and rollback is unsupported.
  2. Never reuse a removed index `id` within the same table (`schema.lock.json` permanently records retired IDs under `retired_indexes`). Allocate a new `id` to change columns, sort direction, or uniqueness.
  3. Call generated `PruneIndexes(ctx, db, branch)` only after every writer running an older schema that could re-add the retired index has stopped.
- **Use `Keys()` vs `Iter()` intentionally**:
  - `Keys()` reads only `0x02` index entries without fetching `0x01` rows (fast for key-only set intersection or counting).
  - `Iter()`, `IterWithCursor()`, and unique lookups (`Get<T>By<Index>`) fetch and cross-check the `0x01` row and return `ErrCorrupt` on mismatch.
  - `.After(cursor)` requires the **same `Snapshot`** across pages for consistent pagination.
  - Comparison predicates (`EQ`, `Between`, `GE`, `GT`, `LE`, `LT`, `Prefix`) exclude `NULL` and `NaN` on the constrained column; passing `NaN` returns no matches. `UNIQUE` treats multiple `NULL` tuples as distinct (`NULLS DISTINCT`), while all `float64` `NaN` bit patterns normalize to one canonical `NaN` and collide under `UNIQUE`.

---

## Unique Constraints and Key Swaps

`WriteTx` maintains `0x01` rows and `0x02` index entries strictly 1:1 on every write. **There is no deferred commit-time uniqueness check.**

### Inspecting Collisions

Both `WriteCollection.Put` (including generated `Put<T>`) and index backfill (`aether.EnsureIndexes`, `aether.RegisterSchemaWithIndexes`, `aether.MigrateSchemaWithIndexes`, and generated `RegisterSchema` / `MigrateSchema`) return `*aether.UniqueViolationError`, which wraps `aether.ErrUniqueViolation`.

```go
var uerr *aether.UniqueViolationError
if errors.As(err, &uerr) {
	// uerr.TableID:     uint32
	// uerr.IndexID:     uint16
	// uerr.Key:         []byte (caller-owned clone of attempted primary key)
	// uerr.ExistingKey: []byte (caller-owned clone of current owner primary key)
}
```

- `errors.Is(err, aether.ErrUniqueViolation)` remains `true`.
- `uerr.Error()` includes only `TableID` and `IndexID`, and `Key` / `ExistingKey` carry `json:"-"`, so logging or `json.Marshal(err)` never leaks raw primary keys.
- A 3-way branch merge collision returns `aether.ErrUniqueConflict` (distinct from `ErrUniqueViolation`) and saves the conflict pair in `DB.Conflicts`.

### Swapping Unique Values Between Two Rows

Never write row A with row B's current unique value before deleting or moving row B:

```go
// WRONG: fails immediately with *aether.UniqueViolationError on the first Put.
// _ = putRow(tx, pkA, uniqueValB)
// _ = putRow(tx, pkB, uniqueValA)

// RIGHT: remove the moving row(s) first within the same atomic Update, then re-insert.
_, err := db.Update("main", func(tx aether.WriteTx) error {
	c, err := tx.Table(tableID)
	if err != nil {
		return err
	}
	if err := c.Delete(pkA); err != nil {
		return err
	}
	if err := c.Delete(pkB); err != nil {
		return err
	}
	if err := c.Put(pkA, rowAWithValB); err != nil {
		return err
	}
	return c.Put(pkB, rowBWithValA)
})
```

---

## `VerifyLazy` vs `VerifyOnOpen` and `.cidx`

An optional portable chunk index sidecar (`<db>.cidx`) maps each committed chunk hash to its first physical frame so readers can skip scanning the entire file on startup.

### Choosing the Right Open Mode

| Workload / Environment | Recommended Mode | Why |
| --- | --- | --- |
| Read-heavy service querying via secondary indexes (`Limit(N)`) or primary-key point lookups, using a trusted `(db, .cidx)` release | `VerifyLazy` + `.cidx` | Near-zero open time, minimal startup page faults, and tiny Go heap delta |
| Reader that immediately scans all rows on startup (e.g. building an in-memory cache) | `VerifyOnOpen` (default) | `VerifyOnOpen` verifies all chunks in parallel (`recoverIndex`). `VerifyLazy` verifies each chunk serially on first touch and adds `.cidx` download latency, which can be slower overall |
| Trusted DB opened lazily for fast first response, later needing full verification or before a `Push` | `VerifyLazy`, then explicit `db.Verify(ctx)` or `ro.Verify(ctx)` | Upgrades a pinned generation to full parallel verification without blocking initial startup |
| Untrusted files, disaster recovery, CI audits, or complete count/graph proof | `VerifyOnOpen` or `aetherctl verify --strict` | `VerifyLazy` trusts the producer of `(db, .cidx)` and detects accidental corruption/truncation/mismatch; it does not prove unvisited subtree counts |

### Hard Constraints

- **Writable `Open` + `DurabilityNormal` + `VerifyLazy` is forbidden**: returns `ErrInvalidVerifyMode`. (`DurabilityNormal` requires full recovery to roll back to the prior synchronized superblock on crash.) Use `DurabilityFull` with `VerifyLazy`, or `VerifyOnOpen` with `DurabilityNormal` + `PersistChunkIndex: true`.
- **`Options.PersistChunkIndex: true` fails fast on unsupported backends**: `Open` immediately returns `ErrChunkIndexUnsupported` before opening or locking the file if `Options.FS` does not implement `storage.ChunkIndexFS`. By contrast, `VerifyLazy` alone (`PersistChunkIndex: false`) falls back to full recovery when the backend lacks index support or `.cidx` is missing/stale/corrupt.
- **Publication timing**: `PersistChunkIndex: true` updates `.cidx` on `Compact`, `AutoCompact`, and clean `Close()` — not on every `Update` (ordinary updates stay in a small in-memory delta). Call `db.WriteChunkIndex(ctx)` to publish immediately.
- **Two-stage export failure**: `ExportSnapshot(..., SnapshotExportOptions{WriteChunkIndex: true})` publishes the durable database first and `.cidx` second. If index publication fails after the DB is durable, it returns the confirmed `CompactStats` together with an error matching `ErrChunkIndexPublish`; rebuild the sidecar with `aetherctl index build <out>` without re-exporting.
- **Inspecting sidecar health**: Use `aetherctl inspect --json <db>` and check `result.chunk_index.available` and `result.chunk_index.matches`. `matches: true` runs the exact same header, table, anchor, and management-tree verification that `VerifyLazy` requires.

---

## Multi-Writer Sync, Conflicts, and Release Snapshots

### Remote Contract and Efficient Uploads

- **Closure invariant (`aether.Remote`)**: Any commit returned by `Remote.GetRef` must have a complete, immutable closure in the remote store (all ancestor commits, schemas, data/table trees, and blobs). Never expire or delete referenced `chunks/` objects. Optional S3/R2/GCS `hints/` objects may be expired via bucket lifecycle rules safely.
- **S3 / Cloudflare R2 configuration and TLS**: `s3remote.NewClient` requires an `https://` endpoint by default (set `s3remote.Config.AllowInsecureHTTP: true` only for plaintext local S3 emulators). For Cloudflare R2, set `s3remote.Config.Region = "auto"` (CLI: `AWS_REGION=auto`) and `PathStyle: true` with your R2 endpoint URL.
- **Multi-writer workflow**:
  - Single-parent linear fast-forward `Push` runs in `O(new commits)` without walking old history.
  - Divergent merge `Push` / `Sync` skips all locally reachable ancestors of the remote head and prunes subtrees/blobs against the remote head plus up to 16 boundary ancestor commits (up to 34 deduplicated roots), avoiding redundant `HEAD`/`PUT`/`GET` requests even when the remote is many commits ahead.
  - Even with fast merge uploads, **prefer pulling before writing (`Pull` -> `Update` -> `Push`, or `Sync`)** in multi-writer pipelines to minimize unnecessary merge commits and unique-index conflicts.
- **Handling `ErrSyncOutcomeUnknown` (`Tag 05`) and branch deletion**:
  - When a network failure leaves CAS publication ambiguous, the database persists a pending intent (`Tag 05`, including an empty ETag when creating a previously absent remote branch).
  - **`Pull` is observation-only**: `Pull` clears `Tag 05` only if the observed remote tip is the pending candidate commit or a descendant of it; otherwise `Pull` never resends `CompareAndSwapRef` and returns `*aether.SyncOutcomeUnknownError` while retaining `Tag 05`.
  - **`Push` and `Sync` reconciliation**: retry with the same `Remote` identity (`ID()`) and `branch`. `Tag 05` is cleared automatically if the remote tip already confirms the candidate (equal or descendant) or if retrying CAS with the same 16-byte operation ID succeeds while the expected ETag still matches. If the remote tip has moved to an unrelated history where the candidate is not an ancestor, `Tag 05` is retained and `*aether.SyncOutcomeUnknownError` is returned rather than silently discarding the intent.
  - **`DeleteBranch` guard**: `DeleteBranch` refuses to delete a local branch while any pending `Tag 05` for that branch exists on any remote (`ErrSyncOutcomeUnknown`).

### Conflict Record Lifecycle (`DB.Conflicts` / `Tag 04`)

- When `Pull`, `Push`, or `Sync` aborts due to `*MergeConflictError`, `ErrUniqueConflict`, `ErrIncompatibleSchema`, `ErrIncompatibleIndex`, `ErrNoCommonAncestor`, or `FastForwardOnly`/`DisableAutoMerge`, it persists a `ConflictHeads{RemoteID, Branch, LocalHead, RemoteHead}` record (`Tag 04`).
- **Auto-pruning condition**: `DB.Merge` alone does **not** prune `Tag 04`. Subsequent `Pull`, `Push`, `Sync`, or `ResolveConflict` calls automatically remove a `Tag 04` entry on `branch` only when **both `LocalHead` and `RemoteHead`** are reachable ancestors of the branch's current head on the same generation.
- **Unintegrated history safety**: If you `DeleteBranch` a non-`main` branch that has a retained conflict and recreate it via `Pull` at `RemoteHead`, `LocalHead` is not an ancestor of the new tip, so the `Tag 04` record is retained and `Compact` continues protecting `LocalHead` until explicitly resolved.

### Release Snapshots (`ExportSnapshot`) vs Local `Compact`

- **Use `ExportSnapshot` for distributing releases**:
  ```go
  stats, err := db.ExportSnapshot(ctx, outPath, aether.SnapshotExportOptions{
      Policy:          aether.RetentionPolicy{KeepLastCommits: 1},
      Branches:        []string{"main"},
      WriteChunkIndex: true, // optional: only if readers use VerifyLazy
  })
  ```
- **Why not in-place `Compact(KeepLastCommits: 1)` on the writer**:
  - `ExportSnapshot` leaves the writer DB untouched (preserving full history and S3 `hints/` generation) and does not hold the writer lock across copy I/O when using `KeepLastCommits` or `KeepAllHistory`.
  - `ExportSnapshot` **always excludes** pending CAS intents (`Tag 05`) and local conflict records (`Tag 04`), so unresolved local conflicts on the writer never bloat exported release files with full history.
  - By contrast, local `Compact` / `AutoCompact` intentionally **preserves** `Tag 04` and its ancestry so unresolved conflicts remain resolvable on the writer.
- **Serverless / tmpfs container pattern**:
  1. Download a single `ExportSnapshot(KeepLastCommits: 1)` release file directly to disk on cold start (avoid buffering the whole file in Go heap).
  2. Follow incremental updates with `SyncOptions{PreserveHistoryBoundaries: true}` (CLI: `aetherctl sync pull --preserve-history-boundaries`) so full `Pull`/`Sync` does not re-download trimmed history.
  3. On memory-backed `/tmp` (tmpfs, no swap), delete superseded release files immediately after swapping readers and closing old snapshots, and cap `GOMEMLIMIT` below `container_memory_limit - max_tmpfs_bytes - os_headroom` because Go's GC does not account for tmpfs file usage.

---

## Google Cloud Storage (`gcsremote`) and Reference Patterns

`github.com/mayahiro/aether-go/gcsremote` implements `aether.Remote` directly over the GCS JSON API (`/download/storage/v1/...`, `/storage/v1/...`, `/upload/storage/v1/...`) using `ifGenerationMatch` conditional writes and zero external dependencies.

### Authentication (`DefaultTokenSource`) and Transport Security

- **4-step standard-library ADC chain** (`gcsremote.DefaultTokenSource()`):
  1. `AETHER_GCS_TOKEN` — static Bearer token (whitespace-trimmed; control characters rejected).
  2. `GOOGLE_APPLICATION_CREDENTIALS` — supports `"type": "service_account"` (RS256 JWT, PKCS#8 and PKCS#1 PEM) and `"type": "authorized_user"`. Missing, unreadable, or unsupported credential files return an explicit error without falling through. OAuth `token_uri` is restricted to official Google HTTPS token endpoints.
  3. Local `gcloud` ADC file — `$CLOUDSDK_CONFIG/application_default_credentials.json` or `$HOME/.config/gcloud/application_default_credentials.json`. If the file does not exist or `$HOME` is unset (such as `FROM scratch` containers on Cloud Run), resolution proceeds directly to step 4.
  4. Cloud Run / GCE metadata server — `http://169.254.169.254` (or validated `GCE_METADATA_HOST`) with `Metadata-Flavor: Google`, using a direct transport with HTTP proxies disabled.
- **Singleflight refresh & cancellation**: Concurrent callers share one bounded token exchange (5s metadata / 15s OAuth2) via a completion channel; a waiter whose `ctx` cancels returns `ctx.Err()` immediately without aborting other callers. For custom auth schemes (e.g. Workload Identity Federation), supply `Config.TokenSource`.
- **Strict HTTPS boundary**: Authenticated requests (`Authorization: Bearer`) strictly require `https://` regardless of `TokenSource` origin. Plaintext `http://` is permitted **only** for anonymous custom/emulator endpoints (`Anonymous: true` or `Endpoint == ""` with `STORAGE_EMULATOR_HOST` and `TokenSource == nil`). `Anonymous: true` against `storage.googleapis.com` is rejected, and HTTP redirects are always disabled.
- **Multi-tenant client sharing (`Client.Sub`)**: Construct one root `*gcsremote.Client` and derive per-tenant clients with `root.Sub("tenants/" + safeID)`. Child clients share the root's `TokenSource` and `*http.Client` connection pool while keeping independent `RemoteID`, verification cache, and CAS receipt state.

### Minimal GCS IAM Permissions

`gcsremote` checks 404 errors using `objects.list` scoped to `prefix` (`storage.objects.list`) and **never** calls `storage.buckets.get`.

| Role | Recommended Minimal Permissions | Notes |
| --- | --- | --- |
| Reader SA | `roles/storage.objectViewer` (`storage.objects.get`, `storage.objects.list`) on the bucket or managed folder prefix | Works secretlessly via Cloud Run metadata ADC |
| Writer SA (least privilege) | `refs/`: `storage.objects.{get,list,create,delete}`<br>`chunks/`, `hints/`: `storage.objects.{get,list,create}` (no `delete`) | GCS requires `storage.objects.delete` to overwrite an existing `refs/` object even with `ifGenerationMatch`; withholding `delete` on `chunks/` protects immutable history. Simple alternative: `roles/storage.objectUser` |

### Tested Reference Patterns (`examples/`)

Use the race-tested packages under `examples/` as starting templates instead of inventing ad-hoc orchestration:

| Pattern Package | Target Workload | Key Invariants Demonstrated |
| --- | --- | --- |
| [`examples/catalog_release`](../../examples/catalog_release) | Public catalog distribution + zero-downtime reader swap on Cloud Run | Pins manifest expected generation before `Pull`/`Update`/`Push`, verifies exported `main` head matches pushed commit, uploads immutable `releases/<commit>.aether` + `.cidx` (`ifGenerationMatch=0`), and atomically swaps `releases/manifest.json` via CAS. Readers show both `MemoryCatalog` (owned `Copy`/clone on `VerifyOnOpen`) and `DiskCatalog` (refcounted `VerifyLazy` swap + separate-copy delta `Pull` matched to manifest commit) |
| [`examples/multitenant_partial`](../../examples/multitenant_partial) | Per-tenant databases on ephemeral `/tmp` with bounded open handles | Validates authorized `tenantID` to a single safe path segment, persists `remote.id` per tenant cache directory and rejects mismatches or missing markers with `ErrRemoteMismatch` before syncing, shares GCS auth and connections via `GCSRemotes` (`Client.Sub`), acknowledges `Put` only after remote `Sync` confirmation, uses fast-forward `Pull` for confirmed reads so transient read errors stay evictable, and blocks LRU eviction while users > 0, unconfirmed writes, unresolved conflicts (`DB.Conflicts`), recovery-needed DBs, or pending `Tag 05` CAS intents exist |
| [`examples/multiwriter_conflicts`](../../examples/multiwriter_conflicts) | Multiple concurrent writers with conflict detection and resolution | Demonstrates delayed-writer auto-merge, `Sync` + `DB.Conflicts`, `Repair` (corrective commit + re-`Sync` auto-pruning `Tag 04`), explicit `ResolveConflict`, and `ExportSnapshot(KeepLastCommits: 1)` excluding unresolved `Tag 04` while writer `Compact` protects it |

---

## Lifetime, Locking, Concurrency, and Durability Rules

| Area | Rule / Invariant | Failure Mode If Violated |
| --- | --- | --- |
| Snapshot borrowing | Slices returned by `Snapshot.Get`, `Scan`, `ReverseScan`, `Table`, and `Diff*` are read-only views into `mmap` valid only until `Snapshot.Close()` (or the next diff step). Always `bytes.Clone` or call generated `<T>View.Copy()` before escaping | Use-after-unmap / corrupted data or panic |
| Snapshot closing | Always `defer snap.Close()` on snapshots from `SnapshotAt` / `SnapshotAtContext`. An open `Snapshot` remains readable and searchable (including `Filter` and `Where`) in memory even after `DB.Close()`, whereas closing the `Snapshot` inside a `Where` predicate stops traversal immediately and returns `ErrClosed` | Holds old physical file open across `Compact` and retains file locks |
| Exclusive writer lock | `Open` acquires an exclusive OS lock (`flock`) on Unix. One writer process owns a DB file; concurrent writers or write CLIs receive `ErrAlreadyOpen` | `ErrAlreadyOpen` on second writer |
| `OpenReadOnly` / `OpenReadOnlyWithOptions` | Opens without locking or repairing. Callers must stop writers or operate on a consistent copy until the handle and all snapshots/diffs close | Torn reads or corruption errors if a writer concurrently mutates/compacts the same file |
| No reentrant writes | Inside an `Update` or `Batch` callback, never call `Update`, `Batch`, `SyncToDisk`, or `Close` on the same `*DB`, and never mutate a transaction while iterating over it | Deadlock or `ErrTxMutateDuringScan` |
| `DB.Batch` callbacks | Callbacks must be idempotent because a peer callback error or panic in the group triggers one individual retry. Calling `runtime.Goexit()` discards that callback's writes | Duplicate side effects if non-idempotent |
| `DurabilityNormal` | Updates may be lost back to the last sync on crash/power loss. Call `db.SyncToDisk(ctx)` at application checkpoints (`Close`, `Compact`, `FlushCache`, and sync local publications also establish durable checkpoints) | Silent loss of acknowledged writes after crash |
| `ErrCommitUnknown` / `ErrCompactUnknown` | Publication outcome is ambiguous after I/O or directory-sync error. Reopen the database and inspect the branch head before retrying (for `ExportSnapshot`, `ErrCompactUnknown` applies only to the exported file; the source DB remains usable) | Duplicate or lost commits if blindly assumed failed |
| Protected and locked output paths | `ExportSnapshot`, `aetherctl snapshot`, and `aetherctl export` reject paths aliasing the DB, `.derived`, `.lock`, or `.cidx` (including symlinks, hard links, and case-insensitive FS aliases) with `os.ErrInvalid`, and refuse to overwrite or race-replace a destination locked by an active writer (`flock` + atomic link publication) with `ErrAlreadyOpen` | `os.ErrInvalid` or `ErrAlreadyOpen` (target untouched) |
| Hybrid search weights and `Exact()` | Each nonzero weight in `Weights(fts, vector)` must be finite in `[1e-100, 1e100]` with at least one positive weight; `TypedQuery.Exact()` enables exhaustive vector scoring regardless of `NearVector` call order | `ErrInvalidQuery` on out-of-range weights |
| `Diff*Context` | Never pass a `nil` `context.Context` (yields `ErrInvalidQuery`). Break out of the iterator loop to release the pinned snapshot immediately | `ErrInvalidQuery` or leaked snapshot reference |
