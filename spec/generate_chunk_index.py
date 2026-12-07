"""Regenerate the Chunk Index v1 vectors with Python's standard library."""
import json
import struct
from pathlib import Path

from vector_blake3 import blake3


def frame(key):
    return struct.pack("<H4BHII4H", 0xAE7B, 1, 1, 0, 0, 1, 12, 0,
                       24, 4, 28, 0) + struct.pack(">I", key)


def seal(data):
    data[120:152] = blake3(data[320:])
    data[288:320] = blake3(data[:288])


def fixture(name, keys, bits):
    log = bytearray()
    entries = {}
    physical = []
    for key in keys:
        raw = frame(key)
        h = blake3(raw)
        location = (8192 + len(log), len(raw))
        entries.setdefault(h, location)
        physical.append((h, *location))
        log.extend(raw.ljust((len(raw)+7) & ~7, b"\0"))
    count = len(entries)
    header = bytearray(320)
    struct.pack_into("<8sIIQ", header, 0, b"AETHERIX", 1, bits, 1)
    struct.pack_into("<Q", header, 56, 8192+len(log))
    struct.pack_into("<Q", header, 104, count)
    if count:
        first, last = physical[0], physical[-1]
        struct.pack_into("<IIQ32s32s", header, 152, first[2], last[2],
                         last[1], first[0], last[0])
    buckets = [0]*(1 << bits)
    table = bytearray()
    for h, (offset, length) in sorted(entries.items()):
        buckets[int.from_bytes(h[:2], "big") >> (16-bits)] += 1
        table.extend(struct.pack("<32sQI", h, offset, length))
    directory = bytearray(4)
    total = 0
    for size in buckets:
        total += size
        directory.extend(struct.pack("<I", total))
    raw = header + directory.ljust((len(directory)+7) & ~7, b"\0") + table
    seal(raw)
    return dict(name=name, generation=1, count=count, fanout_bits=bits,
                log=log.hex(), index=raw.hex())


def invalid_cases(fixtures):
    cases = []

    def add(name, base, pos, value, *, hashes=True, size=None):
        original = bytes.fromhex(fixtures[base]["index"])
        data = bytearray(original)
        data[pos:pos+len(value)] = value
        if hashes:
            seal(data)
        if size is not None:
            data = data[:size].ljust(size, b"\0")
        patches = []
        i = 0
        while i < len(data):
            if i < len(original) and data[i] == original[i]:
                i += 1
                continue
            start = i
            while i < len(data) and (i >= len(original) or data[i] != original[i]):
                i += 1
            patches.append(dict(offset=start, hex=data[start:i].hex()))
        cases.append(dict(name=name, base=fixtures[base]["name"], size=len(data),
                          patches=patches))

    small = bytes.fromhex(fixtures[1]["index"])
    many = bytes.fromhex(fixtures[2]["index"])
    u32 = lambda n: struct.pack("<I", n)
    u64 = lambda n: struct.pack("<Q", n)
    add("magic", 1, 0, b"BADINDEX")
    add("version", 1, 8, u32(2))
    add("fanout_bits", 1, 12, u32(17))
    add("reserved", 1, 112, b"\1")
    add("zero_pad", 1, 232, b"\1")
    add("header_hash", 1, 288, bytes([small[288] ^ 1]), hashes=False)
    add("table_hash", 1, 328, bytes([small[328] ^ 1]), hashes=False)
    add("directory_padding", 2, 320+257*4, b"\1")
    add("count_limit", 1, 104, u64(2**32))
    add("first_length", 1, 152, u32(15))
    add("last_alignment", 1, 160, u64(8193))
    add("last_end", 1, 160, u64(8192))
    add("first_anchor", 1, 168, bytes([small[168] ^ 1]))
    add("last_anchor", 1, 200, bytes([small[200] ^ 1]))
    add("empty_anchor", 0, 168, b"\1")
    add("fanout_start", 1, 320, u32(1))
    add("fanout_end", 1, 324, u32(4))
    add("nonmonotone_fanout", 2, 324, u32(70))
    add("bucket_membership", 2, 324, u32(0))
    add("out_of_order", 1, 328, small[372:416]+small[328:372])
    add("duplicate", 1, 372, small[328:360])
    add("zero_hash", 1, 328, bytes(32))
    add("offset_before_log", 1, 360, u64(8184))
    add("offset_overflow", 1, 360, u64(2**64-8))
    add("unaligned_offset", 1, 360, u64(8193))
    add("short_frame", 1, 368, u32(15))
    add("oversize_frame", 1, 368, u32(2**24+17))
    add("past_tail", 1, 368, u32(2048))
    add("extra_byte", 2, 0, b"", size=len(many)+1)
    add("truncated", 2, 0, b"", size=len(many)-1)
    return cases


def main():
    keys = list(range(68))
    for prefix in (0, 255):
        key = 68
        while blake3(frame(key))[0] != prefix:
            key += 1
        keys.append(key)
    fixtures = [fixture("empty", [], 0), fixture("small", range(5), 0),
                fixture("fanout", keys, 8), fixture("noncanonical", range(5), 4),
                fixture("repeated_last", [0, 1, 0], 0), fixture("single", [3], 0)]
    vectors = dict(version=1, valid=fixtures, invalid=invalid_cases(fixtures))
    path = Path(__file__).resolve().parent / "vectors" / "chunk_index_v1.json"
    path.write_text(json.dumps(vectors, indent=2)+"\n", encoding="utf-8")


if __name__ == "__main__":
    main()
