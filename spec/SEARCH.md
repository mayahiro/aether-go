# Search formats

A query resolves its branch once. Its result carries the commit hash. A complete derived view is identified by commit, schema, table, index kind, generator version and field or model parameters. The optional local sidecar stores columnar groups, term postings and vector graphs. A query can rebuild them from the typed rows. Partial databases fetch missing inputs through the pinned snapshot. Search definitions and models belong to the application.

## Definitions and queries

The version-one JSON object uses the fields in the following example, in the displayed order. Field IDs are unsigned 16-bit numbers. Sort the unique FTS field IDs ascending. Emit UTF-8, compact JSON with Go JSON string escaping, decimal integers and no trailing newline. An absent vector definition omits the vector member. A model definition replaces `field` with `auto_embed_from_field` and includes `model_id` and the lowercase 64-digit `model_hash` after the metric.

```json
{"version":1,"table_id":1,"indexed_fts":[2],"vector":{"field":3,"dimension":256,"metric":"cosine"}}
```

Direct vectors store finite little-endian binary32 components in an ordinary bytes field. The metric is `dot`, `l2` (squared), or `cosine`. Cosine needs a nonzero vector. `EncodeVector` validates and copies components. `NewStaticEmbedder` verifies model bytes. Loading the same model under an application name enables offline text queries. Use `Exact` for exhaustive original-vector scoring.

Conditions use native Go values of the field's type. Use int64 for timestamps. Groups order NULL first and NaN last. Integer sums return int64 or uint64 and can return `ErrAggregateOverflow`. Averages return binary64. Untyped nil denotes a NULL aggregate. BM25 uses an AND by default, with optional OR or normalized-phrase matching. Fusion defaults to reciprocal ranks with a rank constant of 60 and windows of max(64, 4K). Primary-key bytes break all score ties. A required FTS clause also restricts vector eligibility. Choose `linear` to fuse normalized scores.

## Row group version one

All integers are little-endian. A group starts with `ARG1`, followed by five uint32 values giving the row count, field count, key-section byte length, first-key length and last-key length. Each of the field directory entries contains uint16 field ID, one-byte scalar type and codec, then three uint32 values giving the absolute start of the zone and the unpadded lengths of the zone and column data. The first and last keys follow the directory.

Align the following sections to eight bytes with zero padding. The key section contains n+1 uint32 offsets followed by concatenated primary keys. Each field then has a zone, NULL bitmap (low bit first), and column data. A zone begins with uint32 counts of NULL, NaN, positive infinity and negative infinity. Encoded minimum and maximum follow. Each has a one-byte type, with zero alone for absence, eight little-endian bytes for scalars, or uint32 length and bytes for string, bytes and hash. Integer zones end in a signed two's-complement little-endian int128. A float zone ends in four bytes (first word, word count, negative flag, zero), then the nonzero span of magnitude words in little-endian order. Four zero bytes encode zero. The unit is the smallest binary64 subnormal.

| Codec | Column bytes |
| --- | --- |
| 1 | uint64 ordered minimum, one-byte width, seven zero bytes, low-bit-first packed differences. Flip the sign bit for signed and timestamp fields |
| 2 | Repeated pairs of uint32 run length and uint64 ordered value |
| 3 | Contiguous binary64 values |
| 4 | Boolean bitmap, low bit first |
| 5 | Contiguous 32-byte hashes |
| 6 | n+1 uint32 offsets and concatenated values |
| 7 | uint32 dictionary count, dictionary offsets and bytes, then n uint16 codes in row order |

Integer NULL placeholders use the group's ordered minimum. String and bytes columns use equal adjacent offsets for NULL in codec 6, or code zero in codec 7. The NULL bitmap distinguishes these placeholders from present empty values. The dictionary contains sorted unique non-NULL values. Compare aligned sizes and select the smaller encoding, with ties going to codec 1 or 6. Groups accept at most 65,536 rows. Their total aligned size and each variable region must fit uint32.

## AEMB version one

A model starts with `AEMB`, uint16 version 1, uint16 zero, uint32 dimension and uint32 vocabulary size. The following vocabulary-size-plus-one uint64 offsets are relative to the entry region and include zero and the end. Entries have uint32 word byte length, positive finite binary32 scale, normalized UTF-8 word, signed int8 components, and zero padding to the next eight-byte boundary. Sort words in UTF-8 byte order. Hash the complete file with BLAKE3. Embedding takes the longest word at the current code point within each tokenizer run, averages decoded vectors in binary64, normalizes and rounds to binary32.

## Reproduction

Run `python3 spec/generate_search_vectors.py` to recreate the versioned JSON fixtures and the tiny AEMB model. The generator uses Python integers, IEEE binary packing and independently specified token positions. Run `go test ./...` and `go test -tags purego ./...` to read the fixtures through both implementations. [Fixed vectors](vectors)

To recreate the Japanese tables, download UnicodeData.txt and Scripts.txt for Unicode 17.0.0 into one directory and run `python3 internal/fts/gen_tables.py <directory>`. The generator checks both SHA-256 digests. It intersects Letter categories with the Han, Hiragana and Katakana scripts, and derives width mappings and kana compositions from character decompositions. [Unicode 17.0.0 character database](https://www.unicode.org/Public/17.0.0/ucd/) and [Unicode license](../internal/fts/LICENSE.unicode)

The reproducible performance corpus has 100,000 Japanese documents and 104 fixed queries. Run `AETHER_PHASE3_MEASURE=1 CGO_ENABLED=0 go test -timeout 60m -count=1 -run '^TestPhase3Workload$' -v .` to generate and verify the corpus and both models, then measure their queries against exhaustive full-rank fusion. Each model fits in memory and uses 256 or 384 components. The graph uses M=16, construction width 200, search width at least 64 and fourfold candidate rescoring. Search results and timings depend on the data, metric and filtering.
