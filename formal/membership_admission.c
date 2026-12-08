/* Packed state: phase [0:1], fences [2:7], acks [8:10], admit bit 11. */
int step(int state,int op,int i,int term,int auth) {
    if (!auth) return state;
    int phase=state&3, shift=2+2*i, f=(state>>shift)&3;
    if(op==0 && phase==0 && term==2) return (state&~3)|1;
    if(op==1 && phase==1 && term==2) return (state&~(3<<shift))|(2<<shift);
    if(op==2 && phase==1 && term==2 && f==2) return state|(1<<(8+i));
    if(op==3 && phase==1 && term==2 && ((state>>8)&7)==7) return (state&~3)|2;
    if(op==4 && ((term==1 && i!=2 && f==1) || (term==2 && phase==2 && i!=1 && f==2))) return state|2048;
    return state;
}
