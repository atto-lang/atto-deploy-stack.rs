#include <stdint.h>
/* Standalone scalar reference, values stand for distinct fixed 32-byte digests. */
int decision(uint64_t p,uint64_t a,int v,uint64_t b,int w,int op){
    if ((a==0)!=(v==0) || a>p) return 4;
    if(b==0) return 1;
    if(b<p) return 2;
    if(op==1 && a==b && v!=w) return 3;
    return 0;
}
uint64_t next_p(uint64_t p,uint64_t a,int v,uint64_t b,int w,int op){return decision(p,a,v,b,w,op)==0?b:p;}
uint64_t next_a(uint64_t p,uint64_t a,int v,uint64_t b,int w,int op){return decision(p,a,v,b,w,op)==0&&op==1?b:a;}
int next_v(uint64_t p,uint64_t a,int v,uint64_t b,int w,int op){return decision(p,a,v,b,w,op)==0&&op==1?w:v;}
