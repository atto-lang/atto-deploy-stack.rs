/* Packed state: phase [0:1], fences [2:7], acks [8:10], admit bit 11.
 * Invalid packed states return zero (not a valid state); invalid commands on
 * valid states return the unchanged state with no admission. */
static int valid_state(int state) {
    if (state < 0 || state > 2047) return 0;
    int p=state&3, a=(state>>2)&3, b=(state>>4)&3, c=(state>>6)&3, k=(state>>8)&7;
    if(p>2 || a<1 || a>2 || b<1 || b>2 || (c!=0 && c!=2)) return 0;
    if(((k&1) && a!=2) || ((k&2) && b!=2) || ((k&4) && c!=2)) return 0;
    if(p==0) return a==1 && b==1 && c==0 && k==0;
    if(p==2) return a==2 && b==2 && c==2 && k==7;
    return 1;
}
int step(int state,int op,int i,int term,int auth) {
    if (!valid_state(state)) return 0;
    if (auth!=1 || op<0 || op>4 || i<0 || i>2 || term<1 || term>2) return state;
    int phase=state&3, shift=2+2*i, f=(state>>shift)&3;
    if(op==0 && phase==0 && term==2) return (state&~3)|1;
    if(op==1 && phase==1 && term==2) return (state&~(3<<shift))|(2<<shift);
    if(op==2 && phase==1 && term==2 && f==2) return state|(1<<(8+i));
    if(op==3 && phase==1 && term==2 && ((state>>8)&7)==7) return (state&~3)|2;
    if(op==4 && ((term==1 && i!=2 && f==1) || (term==2 && phase==2 && i!=1 && f==2))) return state|2048;
    return state;
}
