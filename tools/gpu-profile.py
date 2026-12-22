"""How long each kernel takes and how busy the GPU is, from an nsys profile.

    nsys profile -t cuda --cuda-event-trace=false --sample=none --cpuctxsw=none \\
        -o live morgul-live ...
    nsys export --type sqlite -o live.sqlite live.nsys-rep
    gpu-profile.py live.sqlite

Leave event tracing off: with it, morgul-live cannot keep up, and the results are
wrong. Uses the middle 60% of the time in which images were corrected. Needs numpy.
"""

import sqlite3,sys
import numpy as np
for f in sys.argv[1:]:
    db=sqlite3.connect(f'file:{f}?mode=ro',uri=True); q=lambda s:db.execute(s).fetchall()
    tabs={t for t, in q("select name from sqlite_master where type='table'")}
    k=q("select k.start,k.end,s.value,k.streamId from CUPTI_ACTIVITY_KIND_KERNEL k join StringIds s on s.id=k.shortName")
    m=q("select start,end,'copy '||copyKind||' '||bytes,streamId from CUPTI_ACTIVITY_KIND_MEMCPY")
    ts=max(e for _,e,n,_ in k if n=='correct'); t0=min(s for s,_,n,_ in k if n=='correct')
    a,b=t0+.2*(ts-t0),t0+.8*(ts-t0); T=b-a
    k=[x for x in k if a<=x[0]<b]; m=[x for x in m if a<=x[0]<b]
    imgs=sum(x[2]=='correct' for x in k)
    def union(xs):
        tot=0;end=0
        for s,e in sorted((x[0],x[1]) for x in xs):
            if e>end: tot+=e-max(s,end); end=e
        return tot
    print(f'== {f}: {T/1e9:.2f} s, {imgs} images, {imgs/T*1e9:.0f}/s')
    for xs in (k,m):
        for n in sorted({x[2] for x in xs}):
            d=np.array([x[1]-x[0] for x in xs if x[2]==n])/1e3
            if len(d)<20: continue
            print(f'  {n:22} n/img {len(d)/imgs:.3f}  us: p5 {np.percentile(d,5):.1f} median {np.median(d):.1f} mean {d.mean():.1f} p99 {np.percentile(d,99):.1f}  sum/time {d.sum()*1e3/T*100:.1f}%')
    print(f'  kernels running {union(k)/T*100:.1f}% of the time; kernels or copies {union(k+m)/T*100:.1f}%; copies {union(m)/T*100:.1f}%')
    ev=np.array(sorted([(x[0],1) for x in k]+[(x[1],-1) for x in k])); lev=np.cumsum(ev[:,1])[:-1]; dt=np.diff(ev[:,0])
    print('  kernels at once, share of busy time:',{int(c):f'{dt[lev==c].sum()/dt[lev>0].sum()*100:.0f}%' for c in range(1,9) if (lev==c).any()},'max',lev.max())
    # busy bursts: merge gaps under 100 us
    xs=sorted((x[0],x[1]) for x in k+m); B=[]; s0,e0=xs[0]; 
    for s,e in xs[1:]:
        if s-e0>50e3: B.append(e0-s0); s0=s
        e0=max(e0,e)
    if len(B)>50: print(f'  bursts (gaps>50us): {len(B)}, median {np.median(B)/1e3:.0f} us, p99 {np.percentile(B,99)/1e3:.0f} us')
    # per stream chain
    ch={}
    chain=[]
    for s,e,n,st in sorted(k+m):
        if n=='gather': ch[st]=s
        elif n.startswith('copy') and st in ch: chain.append(e-ch.pop(st))
    if chain: print(f'  gather start to end of copy, per image: median {np.median(chain)/1e3:.0f} us, p99 {np.percentile(chain,99)/1e3:.0f} us, max {max(chain)/1e3:.0f} us')
    r=q(f"select s.value,count(*),sum(r.end-r.start),max(r.end-r.start) from CUPTI_ACTIVITY_KIND_RUNTIME r join StringIds s on s.id=r.nameId where r.start between {int(a)} and {int(b)} group by 1 order by 3 desc limit 10")
    print('  driver calls (with profiler overhead):')
    for n,c,tot,mx in r: print(f'    {n:34} {c/imgs:8.2f}/img  mean {tot/c/1e3:7.1f} us  {tot/imgs/1e3:7.1f} us/img  {tot/T:5.2f} cores  max {mx/1e3:.0f} us')
