"""Regenerate secondary_index_v1.json with Python's standard library."""
import copy
import json
import math
import struct
import sys
from pathlib import Path

VECTORS = Path(__file__).resolve().parent / "vectors"
IV = [0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
      0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19]
PERM = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]
MASK = 2**32 - 1


def compress(cv, words, counter, length, flags):
    state = [*cv, *IV[:4], counter & MASK, counter >> 32, length, flags]

    def mix(a, b, c, d, x, y):
        for word, dr, br in ((x, 16, 12), (y, 8, 7)):
            state[a] = (state[a] + state[b] + word) & MASK
            v = state[d] ^ state[a]
            state[d] = (v >> dr | v << (32 - dr)) & MASK
            state[c] = (state[c] + state[d]) & MASK
            v = state[b] ^ state[c]
            state[b] = (v >> br | v << (32 - br)) & MASK

    for _ in range(7):
        for i in range(4):
            mix(i, i+4, i+8, i+12, *words[2*i:2*i+2])
        for i in range(4):
            mix(i, 4+(i+1)%4, 8+(i+2)%4, 12+(i+3)%4, *words[8+2*i:10+2*i])
        words = [words[i] for i in PERM]
    return [a ^ b for a, b in zip(state[:8], state[8:])]


def blake3(data):
    def subtree(data, counter):
        if len(data) > 1024:
            cut = 1024 << (((len(data)-1)//1024).bit_length()-1)
            children = compress(*subtree(data[:cut], counter)) + compress(*subtree(data[cut:], counter+cut//1024))
            return IV, children, 0, 64, 4
        cv = IV
        for pos in range(0, max(1, len(data)), 64):
            block = data[pos:pos+64]
            args = (cv, struct.unpack("<16I", block.ljust(64, b"\0")), counter, len(block))
            flags = int(pos == 0)
            if pos+64 >= len(data):
                return (*args, flags | 2)
            cv = compress(*args, flags)

    cv, block, count, length, flags = subtree(data, 0)
    return struct.pack("<8I", *compress(cv, block, count, length, flags | 8))


def tree(entries):
    level = 0
    nodes = [(k, v, 1) for k, v in sorted(entries)]
    while True:
        children, group = [], []

        def flush():
            slots, payload = bytearray(), bytearray()
            offset = 16 + (48 if level else 8) * len(group)
            for k, v, count in group:
                slots.extend(struct.pack("<2H", offset+len(payload), len(k)))
                payload.extend(k)
                if level:
                    slots.extend(struct.pack("<IQ32s", 0, count, v))
                else:
                    slots.extend(struct.pack("<2H", offset+len(payload), len(v)))
                    payload.extend(v)
            body = slots+payload
            header = struct.pack("<H4BHII", 0xAE7B, 1, 2 if level else 1, level, 0, len(group), len(body), 0)
            children.append((group[-1][0], blake3(header+body), sum(n for _, _, n in group)))
            group.clear()

        for item in nodes:
            group.append(item)
            k, v, _ = item
            size = len(k) + (48 if level else 8+len(v))
            if int.from_bytes(blake3(bytes([level])+k)[:4], "little") < size << 20:
                flush()
        if group:
            flush()
        if len(children) == 1:
            return children[0][1].hex()
        level += 1
        nodes = children


def scalar(typ, value):
    if typ == "bool":
        return bytes([int(value)])
    if typ in ("int64", "timestamp_ns"):
        return (int(value)+2**63).to_bytes(8, "big")
    if typ == "uint64":
        return int(value).to_bytes(8, "big")
    if typ == "float64":
        v = float(value)
        bits = int.from_bytes(struct.pack(">d", v or 0.), "big")
        if math.isnan(v):
            bits = 0x7FF8000000000000
        return (bits ^ (2**64-1 if bits >> 63 else 2**63)).to_bytes(8, "big")
    if typ == "hash32":
        return bytes.fromhex(value)
    raw = value.encode() if typ == "string" else bytes.fromhex(value)
    return raw.replace(b"\0", b"\0\xff")+b"\0\0"


def invert(raw):
    return bytes(b ^ 255 for b in raw)


signed = list(map(str, [-2**63, -1, 0, 1, 2**63-1]))
values = dict(bool=[False, True], int64=signed, uint64=["0", "1", str(2**64-1)],
              timestamp_ns=signed, float64=["-Inf", str(-sys.float_info.max), "-1", "-0.0", "+0.0",
                                            "1", str(sys.float_info.max), "+Inf", "NaN"],
              bytes=["", "00", "00ff", "ff"], string=["", "\0", "a", "東京"], hash32=["00"*32, "ff"*32])
cases, orders = [], {}
for typ, vals in values.items():
    for nullable in (False, True):
        for val in ([None]+vals if nullable else vals):
            raw = b"\0" if val is None else bytes([1])*nullable+scalar(typ, val)
            cases.append(dict(type=typ, nullable=nullable, value=val, asc=raw.hex(), desc=invert(raw).hex()))
    distinct = [v for v in vals if v != "-0.0"]
    orders[typ] = dict(asc=[None]+distinct, desc=list(reversed(distinct))+[None])

prefix = b"\xff"*4
defs = [(1, False, False), (65535, True, True)]
entries = []
for idx, unique, desc in defs:
    entries.append((b"\x03"+prefix+struct.pack(">H", idx), bytes([1, unique, 1, 0, 0, desc])))
rows = [(b"a", None), (b"a\0", None), (b"b", ""), (b"c", "\0"), (b"x"*2040, None)]
for pk, val in rows:
    payload = (val or "").encode()
    record = struct.pack("<HHIQII", 1, 1, 0, int(val is None), 24 if payload else 0, len(payload))+payload
    entries.append((b"\x01"+prefix+pk, record))
    for idx, unique, desc in defs:
        col = b"\0" if val is None else b"\1"+scalar("string", val)
        key = b"\x02"+prefix+struct.pack(">H",idx)+(invert(col) if desc else col)
        separate = unique and val is not None
        entries.append((key if separate else key+pk, pk if separate else b""))

fixture = json.loads((VECTORS/"schema_ir_v1.json").read_text())["cases"][0]
source, ir = fixture["input"], fixture["ir"]
index = dict(id=1, name="bool_text", fields=[dict(id=0), dict(id=6, desc=True)])
table = next(t for t in source["tables"] if t["id"] == 1)
table["indexes"] = [index]
ir["indexes"] = [dict(table_id=1, index_id=1, unique=False, fields=[dict(id=0, desc=False), dict(id=6, desc=True)])]
ir["go_names"][0]["indexes"] = ["BoolText"]
rejected = []
for replacement in ([{}], [dict(id=0)], [dict(id=0)]*2, [], [dict(id=i) for i in range(17)]):
    bad = copy.deepcopy(index)
    bad["fields"] = replacement
    if replacement == [dict(id=0)]:
        del bad["id"]
    rejected.append([bad])
rejected.append([index, index])
assert blake3(b"").hex() == "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
assert blake3(bytes(i % 251 for i in range(1025))).hex() == "d00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444"
result = dict(version=1, scalars=cases, orders=orders,
              rows=[dict(pk=k.hex(), value=v) for k, v in rows],
              entries=[dict(key=k.hex(), value=v.hex()) for k, v in sorted(entries)],
              expected_root_hash=tree(entries), oversized_null_pk_bytes=2041,
              schema_input=source, schema_ir=ir, rejected_indexes=rejected)
(VECTORS/"secondary_index_v1.json").write_text(json.dumps(result, indent=2, ensure_ascii=False)+"\n")
