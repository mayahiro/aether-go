"""Run python3 spec/generate_schema_ir.py to rebuild the portable schema IR fixture."""
import copy
import json
from pathlib import Path

vectors = Path(__file__).resolve().parent / "vectors"
physical = json.loads((vectors / "schema_v1.json").read_text())
key = {"source": "collection_key", "type": "bytes"}
fields = [("bool", "bool"), ("int", "int64"), ("uint", "uint64"), ("float", "float64"),
          ("time", "timestamp_ns"), ("bytes", "bytes"), ("text", "string"), ("hash", "hash32")]
search = [{"version": 1, "table_id": 1, "indexed_fts": [6],
           "vector": {"field": 5, "dimension": 2, "metric": "dot"}}]
cases = []
for index, label in enumerate(("Initial", "Evolved"), 1):
    columns = fields + ([("extra", "string")] if index == 2 else [])
    tables = [
        {"id": 1, "name": "rows", "fields": [
            dict(id=i, name=n, type=t, nullable=i >= 5, deprecated=False)
            for i, (n, t) in enumerate(columns)]},
        {"id": 4294967295, "name": "last", "fields": [
            dict(id=0, name="v", type="string", nullable=True, deprecated=False)]}]
    source = dict(spec_version=1, schema_version=index, package="store",
                  tables=[dict(t, primary_key=key, fields=list(reversed(t["fields"])))
                          for t in reversed(tables)], search=search)
    ir = dict(physical=dict(version=index, tables=tables, hash=physical[label]["hash"]),
              primary_keys=[dict(table_id=t["id"], **key) for t in tables], search=search,
              go_package="store", go_names=[dict(table_id=t["id"], table=t["name"].title(),
                  plural=("Rowses" if t["name"] == "rows" else "Lasts"),
                  fields=[f["name"].title() for f in t["fields"]]) for t in tables])
    cases.append(dict(input=source, ir=ir, chunk=physical[label]["bytes_hex"]))
bad = copy.deepcopy(cases[0]["input"])
bad["tables"][0]["fields"][0]["id"] = 1
fixture = dict(version=1, cases=cases, rejected=[bad])
(vectors / "schema_ir_v1.json").write_text(json.dumps(fixture, indent=2) + "\n")
