"""Generate tables.go from the Unicode 17.0.0 UCD directory supplied in argv[1]."""
import hashlib
import itertools
import pathlib
import subprocess
import sys

ucd = pathlib.Path(sys.argv[1])
def read(name, digest):
    data = (ucd / name).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(name + " differs from the Unicode 17.0.0 source")
    return data.decode().splitlines()

letters = set()
width = {}
compose = {}
for row in read("UnicodeData.txt", "2e1efc1dcb59c575eedf5ccae60f95229f706ee6d031835247d843c11d96470c"):
    code, name, category, _, _, decomposition, *_ = row.split(";")
    cp = int(code, 16)
    if category.startswith("L"):
        if name.endswith(", First>"):
            first = cp
        elif name.endswith(", Last>"):
            letters.update(range(first, cp+1))
        else:
            letters.add(cp)
    if 0xff61 <= cp <= 0xff9f:
        width[cp] = int(decomposition.split()[1], 16)
    if not decomposition.startswith("<") and decomposition.endswith((" 3099", " 309A")):
        a, b = (int(x,16) for x in decomposition.split())
        compose[a,b] = cp

allowed = {0x30fc}
for line in read("Scripts.txt", "9f5e50d3abaee7d6ce09480f325c706f485ae3240912527e651954d2d6b035bf"):
    fields = line.split("#")[0].strip().split(";")
    if len(fields) != 2 or fields[1].strip() not in {"Han", "Hiragana", "Katakana"}:
        continue
    interval = [int(x,16) for x in fields[0].strip().split("..")]
    allowed.update(letters.intersection(range(interval[0],interval[-1]+1)))

out = ["// Code generated from Unicode 17.0.0 by gen_tables.py. DO NOT EDIT.", "package fts",
       "var halfwidth = [...]rune{" + ",".join(hex(width[i]) for i in sorted(width)) + "}",
       "var composition = map[[2]rune]rune{"]
out += ["{%#x,%#x}:%#x," % (a,b,x) for (a,b),x in sorted(compose.items())]
out += ["}", "var japanese = [...][2]rune{"]
for _, group in itertools.groupby(enumerate(sorted(allowed)),lambda x:x[1]-x[0]):
    points = list(group)
    out.append("{%#x,%#x}," % (points[0][1], points[-1][1]))
out.append("}")
path = pathlib.Path(__file__).with_name("tables.go")
path.write_text("\n".join(out)+"\n")
subprocess.run(["gofmt","-w",str(path)], check=True)
