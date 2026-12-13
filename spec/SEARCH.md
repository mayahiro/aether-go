# Search formats

A query resolves its branch once. Its result carries the commit hash. A complete derived view is identified by commit, schema, table, index kind, generator version and field or model parameters. The optional local sidecar stores columnar groups, term postings and vector graphs. A query can rebuild them from the typed rows. Partial databases fetch missing inputs through the pinned snapshot. Search definitions and models belong to the application.

## Definitions and queries

The version-one JSON object uses the fields in the following example, in the displayed order. Field IDs are unsigned 16-bit numbers. Sort the unique FTS field IDs ascending. Emit UTF-8, compact JSON with Go JSON string escaping, decimal integers and no trailing newline. An absent vector definition omits the vector member. A model definition replaces `field` with `auto_embed_from_field` and includes `model_id` and the lowercase 64-digit `model_hash` after the metric.

```json
{"version":1,"table_id":1,"indexed_fts":[2],"vector":{"field":3,"dimension":256,"metric":"cosine"}}
```

Direct vectors store finite little-endian binary32 components in an ordinary bytes field. The metric is `dot`, `l2` (squared), or `cosine`. Cosine needs a nonzero vector. `EncodeVector` validates and copies components. `NewStaticEmbedder` verifies model bytes. Loading the same model under an application name enables offline text queries. Use `Exact` for exhaustive original-vector scoring.

Conditions use native Go values of the field's type. Use int64 for timestamps. Groups order NULL first and NaN last. Integer sums return int64 or uint64 and can return `ErrAggregateOverflow`. Averages return binary64. Untyped nil denotes a NULL aggregate.

## Japanese text and tokens

Use the Unicode 17.0.0 character database. The Japanese set is the intersection of Unicode Letter categories with the Han, Hiragana and Katakana scripts, plus the prolonged sound mark U+30FC (`ー`). Normalize each Unicode scalar in input order.

1. Map U+FF61 through U+FF9F to their narrow decomposition targets. Map fullwidth Latin letters and decimal digits to ASCII by subtracting 0xFEE0. Lowercase ASCII A through Z.
2. Compose U+3099 or U+309A with the immediately preceding retained scalar when their pair has a canonical kana composition and no separator intervenes.
3. Retain ASCII `a` through `z`, ASCII decimal digits and the Japanese set. Other scalars act as separators. Collapse consecutive separators to one ASCII space and omit leading and trailing spaces.

Split the normalized string at spaces and at transitions between ASCII and Japanese text. Positions count Unicode scalars from zero, including spaces. Emit each ASCII run as one token of kind 1 at its start. A Japanese unigram has kind 2 and a bigram has kind 3. Both use the position of the first scalar.

* Document indexing emits a unigram at every Japanese scalar followed immediately by the bigram starting there if another scalar remains in the run.
* A one-scalar Japanese query run emits one unigram. Longer query runs emit only overlapping bigrams, from left to right.
* Sort query tokens by ascending `(kind, word)` using UTF-8 byte order for the word. Discard duplicate pairs regardless of position before matching and scoring.

For example, `ｺｰﾋｰ` normalizes to `コーヒー`. The document tokens for `東京都` are `東`, `東京`, `京`, `京都`, `都` in emission order. The query emits `東京`, `京都` before sorting. A document's length counts one per ASCII run and one per Japanese scalar. Spaces and extra bigrams contribute zero.

## Ranking

Use binary64 arithmetic for scores. Break every tie by ascending unsigned lexicographic primary-key bytes, with a shorter prefix first. The [ranking fixture](vectors/search_ranking_v1.json) lists hits in rank order. Parse its decimal scores as binary64 with round-to-nearest, ties to even.

### BM25

The default `and` mode requires every distinct query term. The `or` mode requires at least one. The `phrase` mode additionally requires the normalized query as a contiguous substring with no split inside an ASCII run at either end. Empty normalized queries yield no hits.

Compute statistics over the indexed field before eligibility filters. Let `N` count documents of positive length and `avgDocLen` be their total length divided by `N`. For each distinct query term in sorted order, `df` counts documents containing it and `tf` counts its occurrences in the current document. Start each score at zero and add the following contribution for each matching term. Rank by decreasing score.

```text
k1 = 1.2
b = 0.75
idf = log1p((N - df + 0.5) / (df + 0.5))
score += idf * tf * (k1 + 1) / (tf + k1 * (1 - b + b * docLen / avgDocLen))
```

### Vector scores

Promote binary32 components to binary64 before arithmetic. For each sum, accumulate complete blocks of eight terms in eight initially zero lanes, then reduce as `((s0+s1)+(s2+s3))+((s4+s5)+(s6+s7))`. Add any remaining terms in order. Round products and additions separately.

| Metric | Score for vectors a and b | Order |
| --- | --- | --- |
| `dot` | `sum(a[i] * b[i])` | Descending |
| `l2` | `sum((a[i] - b[i])^2)`, squared Euclidean distance | Ascending |
| `cosine` | `1 - clamp(dot(a,b) / (sqrt(dot(a,a)) * sqrt(dot(b,b))), -1, 1)` | Ascending |

Cosine rejects zero vectors. In a typed query, `Exact()` applies to the final vector selection regardless of the order or repetition of `NearVector`.

### Hybrid fusion

The default window for each ranked list is `max(64, 4*K)`. A required FTS clause restricts vector eligibility to all matching documents before truncating the text list. Weights are ordered text first, then vector, and default to `[1, 1]`. Both must be finite and nonnegative, at least one must be positive, and each nonzero weight must satisfy `1e-100 <= weight <= 1e100`. Invalid weights return `ErrInvalidQuery`.

Skip lists with weight zero when accumulating scores. For each key in either contributing window, add the text contribution first, then the vector contribution. Absence from a list contributes zero. Rank the sums in descending order and take the first K keys.

* Default `rrf` uses `weight / (61 + rank)` with zero-based rank in the corresponding window.
* For `linear`, multiply each normalized score below by its list weight. Here `x` is the original score.

| List | Normalized score |
| --- | --- |
| BM25 | `x / (1 + x)` |
| cosine | `1 - x / 2` |
| l2 | `1 / (1 + x)` |
| dot | `(1 + x / (1 + abs(x))) / 2` |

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

To recreate the Japanese tables, download UnicodeData.txt and Scripts.txt for Unicode 17.0.0 into one directory and run `python3 internal/fts/gen_tables.py <directory>`. The generator checks both SHA-256 digests and derives the Japanese set, width mappings and kana compositions. [Unicode 17.0.0 character database](https://www.unicode.org/Public/17.0.0/ucd/) and [Unicode license](../internal/fts/LICENSE.unicode)

The reproducible performance corpus has 100,000 Japanese documents and 104 fixed queries. Run `AETHER_PHASE3_MEASURE=1 CGO_ENABLED=0 go test -timeout 60m -count=1 -run '^TestPhase3Workload$' -v .` to generate and verify the corpus and both models, then measure their queries against exhaustive full-rank fusion. Each model fits in memory and uses 256 or 384 components. The graph uses M=16, construction width 200, search width at least 64 and fourfold candidate rescoring. Search results and timings depend on the data, metric and filtering.
