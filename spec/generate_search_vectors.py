"""Regenerate the three portable search fixtures and the small offline model."""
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
