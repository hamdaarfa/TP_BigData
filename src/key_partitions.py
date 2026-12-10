"""Répartition des clés sur 6 partitions Kafka (hash murmur2 identique au partitionneur par défaut Java)."""
import json, collections, pandas as pd
from generator import generate
def murmur2(d):
    n=len(d); m=0x5bd1e995; h=(0x9747b28c^n)&0xffffffff
    for i in range(n//4):
        k=d[4*i]|d[4*i+1]<<8|d[4*i+2]<<16|d[4*i+3]<<24
        k=(k*m)&0xffffffff; k^=k>>24; k=(k*m)&0xffffffff; h=(h*m)&0xffffffff; h^=k
    e=n%4; b=n&~3
    if e==3: h^=d[b+2]<<16
    if e>=2: h^=d[b+1]<<8
    if e>=1: h^=d[b]; h=(h*m)&0xffffffff
    h^=h>>13; h=(h*m)&0xffffffff; h^=h>>15
    return h
P=6; res={}
for skew in (0.0,1.0):
    df=generate(100000,zone_skew=skew)
    for key in ("zone","sensor_id","event_id"):
        cache={k:(murmur2(k.encode())&0x7fffffff)%P for k in df[key].unique()}
        c=collections.Counter(df[key].map(cache)); tot=sum(c.values())
        res[f"skew={skew}|key={key}"]={"per_partition":[c.get(i,0) for i in range(P)],
          "max_share_pct":round(100*max(c.values())/tot,1),"ideal_pct":round(100/P,1)}
print(json.dumps(res,indent=1)); json.dump(res,open("../results/key_partitions.json","w"),indent=1)
