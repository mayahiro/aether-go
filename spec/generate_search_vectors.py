"""Regenerate portable search fixtures and the small offline model."""
from collections import Counter
from pathlib import Path
import json
import math
import struct

here = Path(__file__).resolve().parent
def save(name, data):
    (here / "vectors" / (name + ".json")).write_text(json.dumps(
        dict(version=1, **data), ensure_ascii=False, indent=2) + "\n")

examples = [
    ("ＡＢＣ｡東京", "abc 東京", [(1,"abc",0),(2,"東",4),(3,"東京",4),(2,"京",5)]),
    ("ｶﾞ･ﾊﾟ  ゝゞ々ー", "ガ パ ゝゞ々ー", [(2,"ガ",0),(2,"パ",2),(2,"ゝ",4),(3,"ゝゞ",4),(2,"ゞ",5),(3,"ゞ々",5),(2,"々",6),(3,"々ー",6),(2,"ー",7)]),
    ("ﾞ東京都ﾟ", "東京都", [(2,"東",0),(3,"東京",0),(2,"京",1),(3,"京都",1),(2,"都",2)]),
    ("x都9", "x都9", [(1,"x",0),(2,"都",1),(1,"9",2)]),
    ("ㇰ\U000323b0", "ㇰ\U000323b0", [(2,"ㇰ",0),(3,"ㇰ\U000323b0",0),(2,"\U000323b0",1)]),
    ("｡ﾞ", "", []),
]
save("japanese_fts_tokens",dict(cases=[dict(input=s,normalized=n,tokens=[
    dict(kind=k,word=w,pos=p) for k,w,p in ts]) for s,n,ts in examples],
    phrases=[["東京都","都",True],["東京 京都","東京都",False],["東京x東京","東京 東京",False],
             ["xabc 東京","abc 東京",False],["ＡＢＣ｡東京","abc 東京",True]]))

def fbits(x): return struct.pack(">f",x).hex()
def lanes(terms):
    sums=[0.]*8
    stop=len(terms)//8*8
    for i,x in enumerate(terms[:stop]): sums[i%8]+=x
    a,b,c,d,e,f,g,h=sums
    total=((a+b)+(c+d))+((e+f)+(g+h))
    for x in terms[stop:]: total+=x
    return total

def japanese_tokens(normal, query):
    start = 0
    for run in normal.split(" "):
        for i, char in enumerate(run):
            if not query or len(run) == 1:
                yield dict(kind=2, word=char, pos=start+i)
            if i+1 < len(run):
                yield dict(kind=3, word=run[i:i+2], pos=start+i)
        start += len(run)+1

def japanese_case(text, normal):
    return dict(input=text, normalized=normal,
                document=list(japanese_tokens(normal, False)),
                query=list(japanese_tokens(normal, True)))

def frequencies(normal, query):
    return Counter((t["kind"], t["word"]) for t in japanese_tokens(normal, query))

def ranked(scores, descending=True):
    sign = -1 if descending else 1
    return [dict(key=k, score=scores[k])
            for k in sorted(scores, key=lambda k: (sign*scores[k], k))]

def bm25(documents, query):
    counts = {k: frequencies(text, False) for k, text in documents.items()}
    lengths = {k: sum(n for (kind, _), n in tokens.items() if kind == 2)
               for k, tokens in counts.items()}
    n = sum(length > 0 for length in lengths.values())
    average = sum(lengths.values()) / n
    scores = {}
    for term in sorted(frequencies(query, True)):
        df = sum(term in doc for doc in counts.values())
        idf = math.log1p((n-df+0.5)/(df+0.5))
        for key, doc in counts.items():
            tf = doc[term]
            if tf:
                value = idf*tf*2.2 / (tf+1.2*(0.25+0.75*lengths[key]/average))
                scores[key] = scores.get(key, 0.0) + value
    return ranked(scores)

def vector_score(a, b, metric):
    if metric == "l2":
        return lanes([(x-y)**2 for x, y in zip(a, b)])
    dot = lanes([x*y for x, y in zip(a, b)])
    if metric == "dot":
        return dot
    norm = math.sqrt(lanes([x*x for x in a])) * math.sqrt(lanes([y*y for y in b]))
    return 1.0 - max(-1.0, min(1.0, dot/norm))

def fusion(text, vectors, metric, mode, weights):
    scores = {}
    for hits, side, weight in [(text, "fts", weights[0]), (vectors, metric, weights[1])]:
        for rank, hit in enumerate(hits):
            key, x = hit["key"], hit["score"]
            if mode == "rrf":
                value = weight / (61+rank)
            elif side == "fts":
                value = weight * (x/(1+x))
            elif side == "cosine":
                value = weight * (1-x/2)
            elif side == "l2":
                value = weight * (1/(1+x))
            else:
                value = weight * ((1+x/(1+abs(x)))/2)
            scores[key] = scores.get(key, 0.0) + value
    return ranked(scores)

documents = [
    ("a", "東京都 東京都", [-1, 0]),
    ("b", "東京都 コーヒー", [1, 1]),
    ("c", "東京都", [2, 0]),
    ("d", "コーヒー", [1, 0]),
    ("e", "コーヒー", [1, 0]),
    ("f", "大阪", [3, 4]),
]
query_text = "東京都 東京 コーヒー"
query_vector = [1, 0]
weights = [1.25, 0.75]
text_hits = bm25({k: s for k, s, _ in documents}, query_text)
rankings = []
for metric in ["cosine", "l2", "dot"]:
    scores = {k: vector_score(query_vector, v, metric) for k, _, v in documents}
    vectors = ranked(scores, metric == "dot")
    rankings.append(dict(metric=metric, vectors=vectors,
                         rrf=fusion(text_hits, vectors, metric, "rrf", weights),
                         linear=fusion(text_hits, vectors, metric, "linear", weights)))
save("search_ranking_v1", dict(
    tokens=[japanese_case("ｺｰﾋｰ", "コーヒー"), japanese_case("東京都", "東京都"),
            japanese_case("都", "都"), japanese_case("東京 東京", "東京 東京")],
    documents=[dict(key=k, text=s, vector=v) for k, s, v in documents],
    text=query_text, mode="or", vector=query_vector, weights=weights,
    bm25=text_hits, rankings=rankings))

metrics=[]
for a,b in [([],[]),([0],[2]),([-4096,4097],[4098,4097]),
            ([2**26,1,-2**26,.5,4,-2**20,2**-15,0,3],[2**26,1,2**26,.25,4,2**-20,2**15,10,3])]:
    dot=lanes([float(x)*y for x,y in zip(a,b)])
    l2=lanes([(float(x)-y)**2 for x,y in zip(a,b)])
    norm=math.sqrt(lanes([float(x)*x for x in a]))*math.sqrt(lanes([float(x)*x for x in b]))
    metrics.append(dict(a=list(map(fbits,a)),b=list(map(fbits,b)),dot=fbits(dot),l2=fbits(l2),
                       cosine=fbits(1-max(-1,min(1,dot/norm))) if norm else "ErrInvalidVector"))
save("simd_metrics",dict(cases=metrics,invalid=[["7f800000"],["7fc00001"]],
                         integers=dict(a=[-128,127,-1],b=[-128,-128,-2],dot=130),
                         hamming=dict(a="ffffffffffffffff",b="0000000000000000",dimension=33,count=33)))

def pack(fmt,*x): return struct.pack("<"+fmt,*x)
def pad(p): return p+b"\0"*(-len(p)%8)
def strings(values):
    offsets=[0]
    for v in values: offsets.append(len(v)+offsets[-1])
    return pack(str(len(offsets))+"I",*offsets)+b"".join(values)
def val(t,x): return bytes([t])+pack("Q",x%(2**64))
keys=[b"a",b"c",b"z"]
columns=[[-1,2,None],[2**53,1.,None]]
key_bytes=strings(keys)
directory=bytearray(32)
head=pack("4s5I",b"ARG1",3,2,len(key_bytes),1,1)
body=pad(head+directory+b"az")+pad(key_bytes)
total=((1<<53)+1)<<1074
words=[(total>>(64*i))&((1<<64)-1) for i in range(34)]
lo=next(i for i,w in enumerate(words) if w); hi=max(i for i,w in enumerate(words) if w)+1
exact=bytes([lo,hi-lo,0,0])+pack(str(hi-lo)+"Q",*words[lo:hi])
zones=[pack("4I",1,0,0,0)+val(2,-1)+val(2,2)+int(1).to_bytes(16,"little",signed=True),
       pack("4I",1,0,0,0)+bytes([4])+pack("d",1)+bytes([4])+pack("d",2**53)+exact]
payloads=[pack("QB7xB",(1<<63)-1,2,3<<2),pack("3d",2**53,1,0)]
for i,(ty,codec,z,p) in enumerate(zip([2,4],[1,3],zones,payloads)):
    directory[i*16:i*16+16]=pack("HBBIII",i,ty,codec,len(body),len(z),len(p))
    body+=pad(z)+pad(bytes([4]))+pad(p)
body=body[:24]+directory+body[56:]
save("columnar_rowgroup",dict(keys=["61","63","7a"],columns=columns,types=["int64","float64"],
     nulls=[1,1],integer_sum="1",float_sum_subnormal_units=hex(total),encoded=body.hex()))

entries=[]
for word,scale,weights in [("a",.5,[2,0]),("東",1.,[0,2]),("東京",.25,[4,4])]:
    w=word.encode();entries.append(pad(pack("If",len(w),scale)+w+bytes(weights)))
offsets=[0]
for e in entries: offsets.append(offsets[-1]+len(e))
model=pack("4sHHII",b"AEMB",1,0,2,len(entries))+pack("4Q",*offsets)+b"".join(entries)
folder=here.parent/"internal"/"vector"/"testdata"
folder.mkdir(exist_ok=True)
(folder/"tiny.aemb").write_bytes(model)
