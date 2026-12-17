import json
from verify_membership_union import INIT,ACTIONS,step
from collections import deque
def pack(s):
    p,f,k=s
    return p+sum(x<<(2+2*i) for i,x in enumerate(f))+sum(int(x)<<(8+i) for i,x in enumerate(k))
q=deque([INIT]);seen={INIT}
while q:
    s=q.popleft()
    for a in ACTIONS:
        n,ok=step(s,a);op,i,t,auth=a
        print(json.dumps([pack(s),('prepare','fence','ack','activate','command').index(op),i,t,int(auth),pack(n)+2048*ok]))
        if n not in seen:seen.add(n);q.append(n)
