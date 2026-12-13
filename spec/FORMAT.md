# AetherDB Core Format v1

Integers use little-endian encoding except for table and index IDs in table-tree keys and the order-preserving numeric components of secondary-index keys, which use big-endian order. Keys compare lexicographically as unsigned bytes, with a shorter prefix first. A chunk address is the first 32 bytes of unkeyed BLAKE3 over the complete header and body. The zero address denotes an empty tree or an unset field. Stored chunks must have nonzero addresses. Log padding is outside the digest. The hash algorithm is specified by the [BLAKE3 project](https://github.com/BLAKE3-team/BLAKE3-specs).

## Chunk header

| Byte offset | Width | Field |
| ---: | ---: | --- |
| 0 | 2 | Magic 0xae7b (bytes 7b ae) |
| 2 | 1 | Version 1 |
| 3 | 1 | Kind, 1 leaf, 2 internal, 3 commit, 4 blob, 5 schema |
| 4 | 1 | Level, 1 through 255 for internal nodes and zero for other kinds |
| 5 | 1 | Flags, zero |
| 6 | 2 | Entry count for nodes, parent count for commits, zero for blobs, table count for schemas |
| 8 | 4 | Body length in bytes |
| 12 | 4 | Reserved, zero |

The encoded length is exactly 16 plus the body length. Readers check lengths before indexing. Unknown versions, kinds, flags, reserved bits, and inconsistent sizes are invalid.

## Tree nodes

Nodes contain a nonempty fixed-width slot array followed by one contiguous payload area in slot order. Every stored offset is relative to the first byte of the chunk. Keys are unique, strictly increasing and at most 2048 bytes long. Empty keys and values are valid. A node including its header occupies at most 16384 bytes.

| Leaf slot offset | Width | Field |
| ---: | ---: | --- |
| 0 | 2 | Key offset |
| 2 | 2 | Key length |
| 4 | 2 | Value offset |
| 6 | 2 | Value metadata |

Each leaf payload consists of the key followed immediately by its stored value. Values of 0 through 2048 bytes are inline. Their metadata equals their length. Longer values occupy one blob chunk and the leaf stores its 32-byte nonzero address with metadata 0x8020. There are no gaps or trailing bytes.

| Internal slot offset | Width | Field |
| ---: | ---: | --- |
| 0 | 2 | Maximum key offset |
| 2 | 2 | Maximum key length |
| 4 | 4 | Reserved, zero |
| 8 | 8 | Number of records below this child, positive |
| 16 | 32 | Nonzero child address |

Internal payloads contain only the maximum keys. Each child is one level lower and its maximum key and total record count must match the slot. Child key ranges must be disjoint and strictly increasing. Counts must fit in an unsigned 64-bit integer.

## Canonical partition

Sort the final key/value set. The last mutation of each key determines its value or deletion. At level zero consume leaf entries. At higher levels consume child descriptors in key order.

1. Start a node at 16 bytes. Compute the next entry's size increment `s`. A leaf uses `8 + key length + stored value length`. An internal entry uses `48 + maximum key length`
2. If the current node has entries and adding `s` would take it above 16384 bytes, emit it before appending the entry. An exact fit is valid
3. Append the entry. Hash one byte containing the level followed by the entry key (the child's maximum key at internal levels). Interpret digest bytes 0 through 3 as an unsigned little-endian integer `h`. Emit the node including this entry when `uint64(h) < uint64(s) * 1048576`
4. Emit any remaining nonempty node at end of input. Each emission resets the byte count to 16

The target node size is 4096 bytes. The empty tree has zero address, zero records and zero chunks. A single resulting node is the root. Otherwise repeat with each node's maximum key, count and address at the next level. Exceeding level 255 is an error. Incremental construction must reproduce the same bytes as this full construction. A size cut depends on the following entry and the end-of-input cut depends on the absence of a following entry.

## Commits, blobs and branches

A commit has a 32-byte raw data root at offset 16, a 32-byte schema address at 48, a signed 64-bit Unix nanosecond timestamp at 80, a 32-byte table root at 88 and ordered nonzero 32-byte parents starting at 120. A zero schema address requires a zero table root. The body length is exactly `104 + 32 * parent count`. Initial commits have zero parents, regular commits one, and the format supports two-parent merge commits. Merge commits store target then source. Fast-forward moves a branch reference directly. An empty update creates a commit.

A blob holds one raw value of 2049 through 16777216 bytes in its body.

The refs root identifies a tree encoded with the same rules. Its keys are valid UTF-8 branch names of 1 through 255 bytes without normalization or case folding. Each value is an inline, nonzero, 32-byte commit address. A fresh database has an empty refs tree and exposes an uncommitted branch named `main`. Branch creation copies a commit address. Commit ancestry and historical data remain reachable after subsequent updates.

## File layout and durability

Offsets 0 and 4096 hold the two 4096-byte superblocks, A and B. The committed append-only log occupies the half-open range from 8192 to the selected log tail. Each record contains one raw chunk followed by the minimum number of zero bytes needed to align the next record to eight bytes.

| Offset | Width | Superblock field |
| ---: | ---: | --- |
| 0 | 8 | ASCII AETHERDB |
| 8 | 4 | Format version 1 |
| 12 | 4 | Reserved, zero |
| 16 | 8 | Positive generation, odd in A and even in B |
| 24 | 32 | Refs root address |
| 56 | 8 | Log tail, aligned to eight bytes, between 8192 and the physical file size |
| 64 | 8 | Flags, bit 0 for deferred edges, bit 1 for cut history, all higher bits zero |
| 72 | 32 | Local metadata tree root, zero for an empty tree |
| 104 | 32 | Unkeyed BLAKE3-256 over bytes [0,104) |
| 136 | 3960 | Reserved, all zero |

Initialize a zero-length file to 8192 bytes with generation 1 in A, zero flags and roots, log tail 8192 and zero B. Synchronize the file and any new directory entry before reporting success. One process owns a file and serializes its writers.

Under the default full durability mode, for each update append new chunks at the committed tail, skipping duplicate addresses. Synchronize the file including its length. Prepare the next generation, write the full alternate superblock, then synchronize again before publishing or acknowledging the update. Generation increments by one and cannot wrap. A file may reserve space beyond its committed tail.

Before compaction recovery or truncation, reject the entire file if either slot has the database magic and a version above 1, even with an invalid checksum. A version of zero invalidates only its own slot. Validate both superblocks independently and select the highest valid generation. Validate every record through its tail, including its layout, padding and address. Check all reachable child ranges, counts, levels, blob references, commit roots and ancestry, and refs values. An undeclared missing referent, cycle or inconsistent reference is corruption. In full durability mode, corruption reached from the selected header fails recovery. After successful validation discard bytes beyond that tail and synchronize the selected state.

In full durability mode, a crash before the alternate superblock write preserves the prior generation. From the start of that write until successful completion of the second synchronization, either complete generation can survive. After the second synchronization the new generation must survive, including before acknowledgement. An ambiguous publication error requires reopening and checking the branch head. Durability requires a filesystem and device that honor successful synchronization.

By default, compaction preserves all locally reachable history of every public branch, following both parents of each merge up to any declared boundary. A file compacted at generation `G` has valid superblocks for `G` and `G+1`, both pointing at the same refs and tail. Synchronize the replacement before installing it, then persist the namespace change before reporting success. Readers already holding the previous file retain their views across replacement.

### Optional relaxed durability

With `DurabilityNormal`, local updates can publish before disk synchronization. The slot of the last fully synchronized generation is `(generation + 1) & 1`. The first unsynchronized local publication appends its data and writes the opposite superblock with generation +1. Each subsequent unsynchronized publication reuses that same slot with generation +2. Generation overflow is an error. The previous durable header and its log prefix remain available throughout these writes.

A successful disk sync promotes the current slot. Closing the database, installing a compacted file, flushing the fetch cache and publishing local state for remote synchronization also synchronize storage. A process crash or power loss can discard every update since the last complete synchronization, including acknowledged updates.

Both modes use the other valid header when a header fails validation. When the newest valid header references corrupt data, full durability reports corruption. In normal mode recovery tries the other valid header and validates its entire committed prefix and reachable structures. Only after successful verification can recovery retire the failed header, truncate to the recovered tail and synchronize. If neither image verifies, opening fails.

## Schemas and typed records

The body of a kind 5 schema chunk must contain 8 through 16,777,216 bytes inclusive, excluding the 16-byte header and log padding. The schema encoder and decoder reject a body of 16,777,217 bytes with `ErrInvalidSchema`. A stored chunk with an invalid schema body is corrupt.

Rows in the independent table tree use keys consisting of byte 1, a big-endian nonzero uint32 table ID and 1 through 2043 primary-key bytes. The upper bound of the last table is the single byte 2.

A schema (kind 5) starts with its uint32 application version, uint16 table count and two zero bytes. The count matches the chunk entry count. Each table stores uint32 ID, uint16 name length, uint16 positive field count, name bytes and fields. Each field stores uint16 zero-based consecutive ID, uint8 type, uint8 flags, uint16 name length and name bytes. Table IDs increase strictly. Names are unique nonempty UTF-8 byte strings within their namespace. Scalar types 1 through 8 are bool, int64, uint64, float64, timestamp in nanoseconds, bytes, UTF-8 string and 32-byte application hash. Flag bits 0 and 1 mean nullable and deprecated. All schema and row integers use little-endian order. Schema version starts at one. A direct evolution increments it, preserves existing identities and can add tables, append nullable fields or deprecate fields. A branch that introduces version one and evolves through several versions can merge with a branch that still has the common ancestor's schema. If both branches evolve to different schemas, the merge returns `ErrIncompatibleSchema`.

A row begins with uint16 version 1, uint16 field count and four zero bytes. Its NULL bitmap (least significant bit first) occupies the next multiple of eight bytes. Unused bits and padding bytes are zero. Each field has an eight-byte slot. NULL slots are zero. Booleans encode 0 or 1. Signed zero encodes as zero and every floating-point NaN encodes as `7ff8000000000000` in numeric hexadecimal notation. Variable-size values and application hashes use uint32 offset from the row start and uint32 length. Nonempty payloads follow the slots contiguously in field order. Empty strings and bytes have a zero slot. The NULL bit distinguishes an empty value from NULL. Rows can omit nullable fields added in later schema versions.

## Secondary indexes in the table tree

Index entries and definitions share the table tree with rows. Both use a seven-byte prefix consisting of a tag, a nonzero big-endian uint32 table ID and a nonzero big-endian uint16 index ID. Tag 02 holds entries. Tag 03 holds one definition at the exact prefix. Values for both tags must be inline. Other table tags are invalid. The upper bound of the final entry range is the single byte 03 and the upper bound of all definitions is 04.

A definition consists of version 1, flags (bit 0 means unique), a one-byte column count from 1 through 16, and three bytes per column. Each column contains a little-endian uint16 field ID and one flag byte (bit 0 means descending). All unused flag bits are zero. Field IDs must exist in the table and be distinct. The schema supplies the type and nullability.

| Field | Ascending encoding |
| --- | --- |
| bool | One byte, 00 or 01 |
| uint64 | Eight big-endian bytes |
| int64, timestamp_ns | Flip the sign bit, then store eight big-endian bytes |
| float64 | Normalize signed zero and NaN as in Record v1. Complement negative bit patterns and flip the sign bit on other patterns. Store eight big-endian bytes |
| hash32 | The original 32 bytes |
| string, bytes | Replace each 00 with 00 FF, then append 00 00. Strings must be valid UTF-8 |

For a nullable field, encode NULL as 00 and prefix each present scalar with 01. Omitted nullable fields in older rows encode as NULL. Complement every byte of a descending column, including its nullable tag, escape sequences and terminator. Concatenate the column encodings after the 02 prefix. For a unique tuple with all columns present, the inline value holds the primary key. Otherwise append the raw primary key to the tuple and use an empty value. Primary keys have 1 through 2043 bytes, including in unique values. The complete key has at most 2048 bytes. Equal tuples are ordered by ascending primary key in forward scans.

For a column tuple prefix `P`, an equality scan starts at `P || encoded(value)` and ends at its byte-prefix successor. Form a successor by incrementing the last byte below FF and dropping following bytes. For a string or bytes prefix, omit the terminator and include the non-NULL tag when applicable before complementing a descending column. Intersect ordinary comparisons with the present-value range and, for floats, the inclusive range from negative to positive infinity. A NaN comparison argument produces an empty result. Physical forward scans place NULL first on ascending columns and last on descending columns. The canonical NaN participates in uniqueness.

A cursor carries the entire entry key after its seven-byte prefix. Validate its full tuple and primary-key suffix. A forward page starts at the greater of its lower bound and the complete cursor key and skips an exact match. A reverse page ends at the lesser of its exclusive upper bound and the complete cursor key. This preserves prefix-related primary keys and the maximum legal key length.

Readers validate tuple boundaries, flags, canonical floats, UTF-8, escapes, primary keys and value placement against the definition. An entry without its definition is corrupt once the definition range is available. A complete content audit also checks the expected entries against the rows. The portable fixture includes scalar encodings in both directions, definitions, entries and a mixed table-root digest. [Secondary index fixture](vectors/secondary_index_v1.json)

## Local metadata and retention

The local metadata tree uses the following binary keys and values. A branch is its uint16 byte length followed by UTF-8 bytes. A remote ID is a nonzero 32-byte identifier. Hash fields contain the original 32 bytes.

| Tag | Remaining key | Value |
| --- | --- | --- |
| 01 | Empty | Source remote ID for deferred edges |
| 02 | Owner hash, uint8 role, uint16 slot | Deferred target hash |
| 03 | Child commit, uint16 parent slot | Cut parent hash |
| 04 | Remote ID, branch, local tip, remote tip | Empty |
| 05 | Remote ID, branch | Nonzero 32-byte candidate hash, nonzero 16-byte operation ID, uint16 ETag length, ETag bytes |

Tag 05 records a pending compare-and-swap (CAS). Its value is exactly 50 bytes plus the declared ETag byte length. The operation ID occupies bytes 32 through 47 and is represented in JSON by 32 lowercase hexadecimal digits. When `Push` or `Sync` attempts to create an absent remote branch, the expected ETag is empty. An interrupted creation therefore leaves a valid 50-byte value ending in two zero bytes. For a positive length, the ETag must be a strong validator enclosed in double quotes. Each interior byte must be 0x21, 0x23 through 0x7e, or 0x80 through 0xff. Reject an all-zero candidate or operation ID, a truncated or mismatched length, or an invalid nonempty ETag as corruption.

`Pull` only observes a pending publication. If the remote tip does not confirm the candidate directly or through ancestry, the record remains and the caller receives `ErrSyncOutcomeUnknown`. `Push` and `Sync` can retry with the same operation ID when the expected ETag still matches. A pending publication to any remote prevents deletion of the corresponding local branch.

Roles 1 through 6 designate raw root, table root, schema, parent, internal child and leaf blob. Singular roles use slot zero. Metadata, reference trees, conflict heads and pending candidates are local recovery roots. A boundary permits only its named edge. Each publication removes all deferred edges to chunks it materializes, including chunks shared with the reference or metadata tree. Before publishing a restored branch tip, verify its reachable graph with the final boundary metadata. When publication resolves a deferred edge, verify all resulting branch tips, conflict tips and pending candidates. A deferred data blob does not prevent merge-base schema validation when all ancestry and schemas are present. The new roots and flags commit with those chunks. An ancestry query can use any uncut path. A merge uses the maximal common ancestor it can prove from the retained history and reports a history boundary if a cut leaves the choice unresolved. Full fetch restores cut edges in the fetched history. When a pending ref update is reconciled, observing the candidate as the current tip or its ancestor releases the pending record. A matching tip and operation ID also confirm the original CAS.

Limited compaction preserves public branch tips, conflict tips (04) and nonzero pending candidates (05). The count limit uses shortest parent-edge distance from any protected tip, with distance zero for the tip. The age limit follows connected parents whose timestamps meet the cutoff. Their union is retained, along with all locally reachable ancestors of each unresolved conflict's current branch tip and both recorded tips. A newly excluded local parent gets a cut edge (03). A deferred parent (02) can become a cut only at the count frontier, with no age limit and outside protected conflict ancestry. Otherwise it stays deferred. Existing cuts are preserved until history is fetched again. Synchronization operations (`Pull`, `Push`, `Sync`) and `ResolveConflict` automatically remove a conflict record (04) on a branch once both its `LocalHead` and `RemoteHead` are locally reachable ancestors of the branch tip on the same generation (`DB.Merge` alone does not prune conflict records). Non-destructive snapshot export (`ExportSnapshot`) always omits pending candidates (05) and local conflict records (04) from the exported file while preserving them in the source database.

## Conformance fixtures

The unkeyed hash tests cover all input lengths in the [official BLAKE3 1.8.2 vectors](https://github.com/BLAKE3-team/BLAKE3/blob/1.8.2/test_vectors/test_vectors.json).

The four tree fixtures in [vectors](vectors) contain sorted input entries, an expected data root, and all reachable leaf, internal and blob chunks, deduplicated and ordered by raw hash. Hex strings use lowercase. The bytes exclude padding and the fixture version is 1.

The diff fixture pins ordered changes with separate blob flags and nullable hex values. An empty hex string is a present empty value. The merge fixture pins a criss-cross graph, signed timestamps, ordered parents, the selected maximal common ancestor, conflict order, and outcomes for abort, ours and theirs.

The record, schema, CAS protocol and file fixtures pin canonical bytes, recovery and signed requests. The file fixture covers a clean typed commit with a readable row and a partial database with all five metadata tags. The [format boundaries](vectors/format_boundaries_v1.json) give raw tag 05 keys and values in hex and compact recipes for schema bodies. Each recipe uses version 1, one table named `t` with ID 1 and 256 consecutive boolean fields with flags zero. Each field name is its three-digit decimal ID padded on the right with ASCII `x` to 65,535 bytes, except the last field which uses `last_name_bytes`.

Run `go test ./...` to check all 18 conformance fixtures. Regenerate the tree, history, record, schema, file and format boundary fixtures with `go test -count=1 -run '^(TestGenerateVectors|TestGenerateHistoryVectors|TestGenerateFormatVectors)$' . -args -write-vectors`, the schema IR with `python3 spec/generate_schema_ir.py`, the secondary index fixture with `python3 spec/generate_secondary_index.py`, the chunk index fixture with `python3 spec/generate_chunk_index.py` and the four search fixtures with `python3 spec/generate_search_vectors.py`.

## Optional chunk index sidecar (.cidx)

Chunk Index v1 maps each distinct committed chunk hash to its first physical frame in a Format v1 database. It is independent of the derived-index cache. All integers are little-endian. File names, inode numbers and device IDs do not participate in the encoding.

| Header offset | Width | Field |
| ---: | ---: | --- |
| 0 | 8 | ASCII `AETHERIX` |
| 8, 12 | 4 each | Version 1, fanout bits |
| 16, 24, 56, 64, 72 | 8, 32, 8, 8, 32 | Generation, refs, tail, flags, meta root, exactly as in the selected superblock |
| 104, 112 | 8 each | Distinct entry count N, zero |
| 120 | 32 | BLAKE3 of all bytes from offset 320 to EOF |
| 152, 156, 160 | 4, 4, 8 | First frame length, last frame length, last frame offset |
| 168, 200 | 32 each | First and last physical frame hashes |
| 232 | 56 | Zero |
| 288 | 32 | BLAKE3 of header bytes [0, 288) |

Set B to 2 raised to the power of fanout bits. The header is followed by B+1 cumulative uint32 entry positions, starting at zero and ending at N. Adjacent positions delimit the entries with that many leading hash bits, taken most significant bit first. Zero-pad the directory to an eight-byte boundary. Writers choose 0 bits for N < 64, 8 for N < 4096, 12 for N < 65536 and 16 otherwise. Readers accept every width from 0 through 16.

Each 44-byte entry contains its 32-byte hash, uint64 frame offset and uint32 frame length (including its 16-byte header). Use unaligned little-endian loads even at odd array positions. Hashes are nonzero and strictly increasing in unsigned byte order. Frame offsets are eight-byte aligned and at least 8192. Frame lengths range from 16 to 16 + 2^24 bytes. The padded end of each frame must fit within the committed tail. The count may not exceed either 2^32-1 or floor((tail-8192)/16). Use checked wide arithmetic. The exact file length is 320 + roundUp8((B+1)*4) + N*44.

Read and validate the 320-byte header, its digest, the superblock fields, anchor ranges, count and file length before mapping the sidecar. Check the table digest, every directory boundary, padding, entry order, bucket and location. An empty log has zero entries and all anchor fields zero. Its canonical index occupies 328 bytes. For a nonempty log, decode and hash the physical frames at 8192 and at the last offset, including checking their zero alignment padding. The first frame must match its indexed location. The final padded end equals the tail and its hash must occur in the index. A repeated last hash can point to an earlier occurrence in the table. A single frame has identical anchors. Distinct anchor frames must not overlap.

Lazy open assumes a verified producer and detects accidental corruption, truncation and mismatched pairs. It checks the management trees, boundary owners and commit heads, and verifies chunks on first use. A traversal checks separators on the edges it visits. Counts in unvisited subtrees and completeness of a deliberately rewritten index require a full verification. An unusable sidecar falls back to full database recovery. Lazy open reduces startup latency and memory for point lookups and indexed range queries; readers that immediately scan every row on startup should prefer full parallel verification (`VerifyOnOpen`) or call `Verify` explicitly so chunks are not verified serially on first access. `aetherctl inspect` evaluates the same header, table, anchor and management-tree checks to report `chunk_index.matches`. Writers create a new 0600 file, sync it, rename it atomically and sync its parent directory. A reader can retain a mapping of the previous inode across publication. The canonical writer and reader cases include independently generated byte strings. [Chunk Index v1 vectors](vectors/chunk_index_v1.json)
