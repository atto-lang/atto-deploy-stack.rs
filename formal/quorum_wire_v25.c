typedef unsigned char u8;
typedef unsigned long long u64;
static u8 buf[174];
__attribute__((visibility("default"))) u8* input(void){return buf;}
static int nonzero(const u8*p,int n){for(int i=0;i<n;i++)if(p[i])return 1;return 0;}
static u64 read64(const u8*p){u64 x=0;for(int i=0;i<8;i++)x=(x<<8)|p[i];return x;}
static int valid(u64 x){return (x>>16)!=0&&(x&65535)!=0;}
__attribute__((visibility("default"))) int decode(int n){
 if(n<5||n>173)return 0;
 if(buf[0]!=65||buf[1]!=84||buf[2]!=81||buf[3]!=49)return 0;
 int k=buf[4],expected=0,o=0;
 switch(k){case 1:expected=125;o=53;break;case 2:if(n<46)return 0; if(buf[45]>1)return 0;expected=110+40*buf[45];o=37;break;case 3:expected=157;o=53;break;case 4:expected=173;o=69;break;default:return 0;}
 if(n!=expected||!nonzero(buf+5,16))return 0;
 if((k==2&&!nonzero(buf+21,16))||(k==4&&!nonzero(buf+53,16)))return 0;
 u64 b=read64(buf+o);if(!valid(b))return 0;
 if(k==2&&buf[45]){u64 p=read64(buf+46);if(!valid(p)||p>b)return 0;}
 return 1;
}
