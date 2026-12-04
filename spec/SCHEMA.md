# Schema IR version one

A schema input declares `spec_version: 1`, a physical `schema_version` starting at one, a Go `package`, an array of `tables`, and optional `search` definitions. Each table has a nonzero uint32 `id`, a unique `name`, a `primary_key` with source `collection_key` and type `bytes`, and contiguous zero-based `fields`. Each field specifies its numeric `id`, `name`, `type` and `nullable` flag. Omitted `deprecated` means false. Table and field names may have a Go-specific `go_name`. The physical key is an independent byte string between 1 and 2043 bytes. [Complete input](../examples/orders/orders.aether.schema.json)

Generate the application bindings and optionally emit the canonical IR:

```sh
aether-gen --in orders.aether.schema.json --out store_aether.go --ir schema.ir.json
aether-gen --in orders.aether.schema.json --out store_aether.go --ir schema.ir.json --check
```

IR objects contain `physical` (version, tables ordered by ID, fields ordered by ID, and lowercase schema chunk digest), `primary_keys`, canonical `search` definitions, `go_package` and `go_names`. The last two members describe identifiers for the Go backend. The eight physical types are bool, int64, uint64, float64, timestamp_ns, bytes, string and hash32. Search properties and Go names do not participate in the physical digest. [Core format](FORMAT.md) and [search definitions](SEARCH.md)

Keep the generated Go file and `schema.lock.json` together. The lock records the complete physical history, current physical keys and search definitions. Compatible physical changes advance one version per commit. Call the generated `MigrateSchema(ctx, db, branch)` before writing with a new schema. It returns the observed or candidate commit and any error. The default database format supports schemas. The physical digest covers the complete version-one schema chunk, including its header. Adding a table, appending nullable fields or deprecating fields preserves old rows. Incompatible search changes require `--allow-search-change`. Use `aetherctl derived rebuild` with the updated definition. Generation holds the adjacent `.guard` file lock across output replacement and publishes the schema lock last. The empty guard file stays beside the lock for reuse across concurrent invocations. You can exclude it from version control. Checking only reads files.

The generated query borrows its snapshot. Use the caller's snapshot until iteration and all borrowed values are finished. Physical key tokens restrict the range. Field tokens specify row conditions. Predicates passed to `Where` run in order. With the compiler wrapper, unbounded row iteration requires `AllowFullScan()`. Transaction queries also require a physical key constraint or `AllowFullScan()` for `Count`, `Sum`, `Min`, `Max` and `Avg`, since they scan staged rows. Snapshot aggregates with declarative filters can use projections. The wrapper diagnoses changes to a transaction during its own scan, including calls to the generated `RegisterSchema(tx)`. `MatchFTS` and `NearVector` together require a full-text match by default. `RequireFTS(false)`, `Fusion`, `Weights`, `Window` and `TopK` configure hybrid ranking. [Generated example and executable tests](../examples/orders)

`Desc()` orders iteration and `Where` evaluation by descending physical key, including staged transaction rows. The range stays half-open. Stopping iteration ends predicate evaluation. Order-independent predicates produce the same aggregate results in either direction. Ranked `MatchFTS` or `NearVector` combined with `Desc()` returns `ErrInvalidQuery`. Descending plans preserve full-scan diagnostics and support the same single-field int64 fusion as ascending plans.

To compile a consumer with fusion, put `aether-fuse` on PATH and pass `-toolexec=aether-fuse` to Go build or test. Set `AETHER_FUSE_DUMP=1` to inspect transformed source on standard error. The compiler wrapper reads exported metadata from its actual package archives. In a snapshot key range it can reuse one required int64 field read for declarative filters and pure getter comparisons on the same field. Signed numeric literals and named constants qualify. Other Go predicates execute in their original order.

## Reproducing the portable fixture

From the module root, run `python3 spec/generate_schema_ir.py` to regenerate `spec/vectors/schema_ir_v1.json`. The script assembles the expected IR separately and takes the original and evolved schema bytes and BLAKE3 digests from the existing physical schema fixture. The conformance test decodes the input, compares the IR, encodes each physical schema with the core encoder and checks its chunk and address. [Schema IR fixture](vectors/schema_ir_v1.json) and [physical schema fixture](vectors/schema_v1.json)
