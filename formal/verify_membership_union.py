"""Bounded replacement of one provider boot, with union fencing."""
from itertools import product
from collections import deque, Counter
OLD=(0,1); NEW=(0,2); UNION=(0,1,2)
INIT=(0,(1,1,0),(False,False,False))
ACTIONS=list(product(('prepare','fence','ack','activate','command'),range(3), (1,2), (False,True)))
def step(s,a,mutant=''):
    phase,fences,acks=s; op,i,term,auth=a
    if not auth and mutant!='auth': return s,False
    f=list(fences); k=list(acks); p=phase; admit=False
    if op=='prepare' and phase==0 and term==2: p=1
    if op=='fence' and phase==1 and term==2: f[i]=2
    if op=='ack' and phase==1 and term==2 and (f[i]==2 or mutant=='fence'): k[i]=True
    if op=='activate' and phase==1 and term==2 and all(k[j] for j in (NEW if mutant=='new_only' else UNION)): p=2
    if op=='command':
        if term==1: admit=i in OLD and f[i]==1
        else: admit=(phase==2 or mutant=='early') and (i in NEW or mutant=='removed') and f[i]==2
    return (p,tuple(f),tuple(k)),admit

def main():
    seen={INIT}; q=deque([INIT]); counts=Counter(); mutations=Counter()
    while q:
        s=q.popleft()
        for a in ACTIONS:
            n,ok=step(s,a); p,f,k=n
            assert p>=s[0] and all(x>=y for x,y in zip(f,s[1]))
            assert all(not k[i] or f[i]==2 for i in UNION)
            if p==2: assert all(x==2 for x in f) and all(k)
            if ok: assert a[3] and (a[1] in OLD and p!=2 if a[2]==1 else a[1] in NEW and p==2)
            counts['cases']+=1; counts['admitted']+=ok; counts['changed']+=n!=s
            for m in ('auth','fence','new_only','early','removed'):
                mutations[m]+=step(s,a,m)!=(n,ok)
            if n not in seen: seen.add(n);q.append(n)
    assert all(mutations.values())
    print(dict(states=len(seen),**counts),dict(mutations))
if __name__=='__main__':main()
