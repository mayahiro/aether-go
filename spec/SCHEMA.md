# Schema IR version one

A schema input declares `spec_version: 1`, a physical `schema_version` starting at one, a Go `package`, an array of `tables`, and optional `search` definitions. Each table has a nonzero uint32 `id`, a unique `name`, a `primary_key` with source `collection_key` and type `bytes`, and contiguous zero-based `fields`. Each field specifies its numeric `id`, `name`, `type` and `nullable` flag. Omitted `deprecated` means false. Table and field names may have a Go-specific `go_name`. The physical key is an independent byte string between 1 and 2043 bytes. [Complete input](../examples/orders/orders.aether.schema.json)

Generate the application bindings and optionally emit the canonical IR:

```sh
aether-gen --in orders.aether.schema.json --out store_aether.go --ir schema.ir.json
aether-gen --in orders.aether.schema.json --out store_aether.go --ir schema.ir.json --check
```

IR objects contain `physical` (version, tables ordered by ID, fields ordered by ID, and lowercase schema chunk digest), `primary_keys`, canonical `search` definitions, `go_package` and `go_names`. The last two members describe identifiers for the Go backend. The eight physical types are bool, int64, uint64, float64, timestamp_ns, bytes, string and hash32. Search properties and Go names do not participate in the physical digest. [Core format](FORMAT.md) and [search definitions](SEARCH.md)

Each entry in `go_names` includes the resolved `plural` query name. Table names ending in s, x, z, ch or sh take es. A consonant followed by y becomes ies. Other names take s. Generated identifiers use Go initialisms such as ID, URL, UUID and JSON. Update `aether-fuse` first, regenerate with `aether-gen`, then update call sites or pin previous spellings in the schema with `"go_plural": "Actresss"` on a table or `"go_name": "CoverImageUrl"` on a field. Key and Copy are reserved field names. A generated view's Copy method owns its key and column data.

Keep the generated Go file and `schema.lock.json` together. The lock records the complete physical history, current physical keys and search definitions. Compatible physical changes advance one version per commit. Call the generated `MigrateSchema(ctx, db, branch)` before writing with a new schema. It returns the observed or candidate commit and any error. The default database format supports schemas. The physical digest covers the complete version-one schema chunk, including its header. Adding a table, appending nullable fields or deprecating fields preserves old rows. Incompatible search changes require `--allow-search-change`. Use `aetherctl derived rebuild` with the updated definition. Generation holds the adjacent `.guard` file lock across output replacement and publishes the schema lock last. The empty guard file stays beside the lock for reuse across concurrent invocations. You can exclude it from version control. Checking only reads files.

The generated query borrows its snapshot. Use the caller's snapshot until iteration and all borrowed values are finished. Physical key tokens restrict the range. Field tokens specify row conditions. Predicates passed to `Where` run in order. With the compiler wrapper, unbounded row iteration requires `AllowFullScan()`. Transaction queries also require a physical key constraint or `AllowFullScan()` for `Count`, `Sum`, `Min`, `Max` and `Avg`, since they scan staged rows. Snapshot aggregates with declarative filters can use projections. The wrapper diagnoses changes to a transaction during its own scan, including calls to the generated `RegisterSchema(tx)`. `MatchFTS` and `NearVector` together require a full-text match by default. `RequireFTS(false)`, `Fusion`, `Weights`, `Window` and `TopK` configure hybrid ranking. [Generated example and executable tests](../examples/orders)

`Desc()` orders iteration and `Where` evaluation by descending physical key, including staged transaction rows. The range stays half-open. Stopping iteration ends predicate evaluation. Order-independent predicates produce the same aggregate results in either direction. Ranked `MatchFTS` or `NearVector` combined with `Desc()` returns `ErrInvalidQuery`. Descending plans preserve full-scan diagnostics and support the same single-field int64 fusion as ascending plans.

To compile a consumer with fusion, put `aether-fuse` on PATH and pass `-toolexec=aether-fuse` to Go build or test. Set `AETHER_FUSE_DUMP=1` to inspect transformed source on standard error. The compiler wrapper reads exported metadata from its actual package archives. In a snapshot key range it can reuse one required int64 field read for declarative filters and pure getter comparisons on the same field. Signed numeric literals and named constants qualify. Other Go predicates execute in their original order.

## Reproducing the portable fixture

From the module root, run `python3 spec/generate_schema_ir.py` to regenerate `spec/vectors/schema_ir_v1.json`. The script assembles the expected IR separately and takes the original and evolved schema bytes and BLAKE3 digests from the existing physical schema fixture. The conformance test decodes the input, compares the IR, encodes each physical schema with the core encoder and checks its chunk and address. [Schema IR fixture](vectors/schema_ir_v1.json) and [physical schema fixture](vectors/schema_v1.json)

## Declarative secondary indexes

A table can declare an ordered tuple of field IDs. Each index requires an ID in 1 through 65535, a nonempty unique name and one through sixteen distinct fields. Each field requires its zero-based ID. The optional flags `unique` and `desc` default to false. The optional `go_name` overrides the exported index name.

```json
"indexes": [
  {"id": 1, "name": "slug", "unique": true, "fields": [{"id": 0}]},
  {"id": 2, "name": "maker_date", "fields": [{"id": 1}, {"id": 2, "desc": true}]}
]
```

The lock records active and retired physical definitions. Removing an index permanently retires its ID within its table, even for an identical replacement. Introduce a new ID to change columns, order or uniqueness. New indexes may reference active fields. Deprecating an already indexed field preserves maintenance. Index-only changes keep the physical schema version. Schemas with no index history omit index metadata from the lock and IR.

Generated registration and the final migration step backfill all new indexes atomically. A duplicate non-NULL unique tuple aborts the change with `*aether.UniqueViolationError` (wrapping `ErrUniqueViolation` with `TableID`, `IndexID`, and caller-owned `Key` / `ExistingKey` omitted from `Error()` and JSON). Multiple NULL tuples are distinct. All NaNs share one unique value. Uniqueness is checked immediately on every `Put` rather than deferred to commit; to swap a unique value between two rows in one transaction, delete the moving row(s) first and then insert. Writers on the same physical schema maintain every built definition, including indexes absent from their generated code. After all writers that can reintroduce retired definitions stop, call the generated `PruneIndexes` to remove the explicit retired set. Upgrade every reader, writer, CLI and remote validator before adding the first index. Opening an indexed database or retained indexed history with an earlier runtime can lose a generation during recovery. Rollback to that runtime is unsupported.

Because secondary index entries live in the `TableRoot` Prolly Tree, monotonic/time-series keys (such as a descending timestamp suffix) concentrate writes in a few leaves, whereas scattered high-cardinality keys (such as UUIDs, external IDs, or URLs) rewrite a separate leaf per modified row and increase sync chunk requests and snapshot size proportionally. Declare scattered indexes only for columns that genuinely require indexed lookups or `UNIQUE` enforcement.

For a table named Video the example generates `GetVideoBySlug(s, slug)` and `VideosByMakerDate(s).EQ(maker).Between(start, end)`, with corresponding transaction readers. EQ and nullable IsNull advance one column. Range comparisons and string/bytes Prefix finish the tuple constraints. Comparisons exclude NULL and NaN on the constrained column. NaN arguments yield no matches. Prefix accepts embedded zero bytes. Desc reverses the entire scan. After copies the cursor from Keys or IterWithCursor and resumes strictly beyond that entry in the traversal direction. Use the same snapshot for successive pages.

Keys reads index entries alone. Iter, IterWithCursor and unique lookups cross-check the fetched row. Filter and Where return a row-only plan. Limit counts matches after predicates and Count honors the same bounds, cursor and limit. Two key streams can be intersected in constant memory when their residual sort orders agree. A merge between incompatible definitions fails with ErrIncompatibleIndex. A uniqueness collision across branches fails with ErrUniqueConflict and synchronization retains the conflicting heads.

Run `aetherctl verify --verify-indexes --json <db>` for a full row-to-index comparison at each distinct branch head. A successful report adds `indexes_verified: true`. Run `python3 spec/generate_secondary_index.py` from the module root to regenerate the language-independent fixture. [Physical encodings](FORMAT.md#secondary-indexes-in-the-table-tree)
