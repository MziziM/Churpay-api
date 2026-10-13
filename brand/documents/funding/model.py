# Churpay funding model: self-funded vs funded, same rules for both. Run this, then gen.py, then ../build.py.
# Funding model: self-funded vs funded, Nov 2026 - Oct 2028, same rules for both.
import json, os
os.chdir(os.path.dirname(os.path.abspath(__file__)))
MONTHS=[(2026,11),(2026,12)]+[(2027,m) for m in range(1,13)]+[(2028,m) for m in range(1,11)]
LBL=["Nov 26","Dec 26"]+[f"{['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][m-1]} 27" for m in range(1,13)]+[f"{['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct'][m-1]} 28" for m in range(1,11)]
PAY=1280; STARTER=400; F={'GP':1.0,'KZN':0.86,'EC':0.80,'WC':0.85,'LM':0.80,'OT':0.80}  # OT: Free State, North West, Northern Cape
CHURN=0.01; REP_FIXED=13000; REP_COMM=6000  # base+fuel; commission+bonus at 10 paying
def idx(y,m): return MONTHS.index((y,m))
def run(hires, extra_cost, denom_from=None, denom_per=0, name="", rate=10):
    # hires: list of (month_index, region, count) ; negative count = promotion out
    reps=[]  # [start, end, region]; a promoted rep stops selling from the month of promotion
    for i,r,c in hires:
        if c>0: reps += [[i,10**6,r] for _ in range(c)]
        else:
            for _ in range(-c):
                for x in reps:
                    if x[2]==r and x[0]<=i and x[1]==10**6: x[1]=i; break
    paying={k:0.0 for k in F}; paying['GP']=3.0; starter={k:0.0 for k in F}
    rows=[]; cash=0; low=0; lowm=None; cum_rev=0; cum_cost=0; first_profit=None
    for t,(y,m) in enumerate(MONTHS):
        active=[(x[0],x[2]) for x in reps if x[0]<=t<x[1]]
        selling=[(s,r) for s,r in active if t-s>=1]
        for k in F: paying[k]*= (1-CHURN); starter[k]*=(1-CHURN)
        for s,r in selling: paying[r]+=rate; starter[r]+=5
        if denom_from is not None and t>=denom_from: paying['GP']+=denom_per*0.5*rate/10; paying['KZN']+=denom_per*0.3*rate/10; paying['EC']+=denom_per*0.2*rate/10
        rev=sum(paying[k]*PAY*F[k]+starter[k]*STARTER*F[k] for k in F)
        churches=sum(paying.values())+sum(starter.values())
        rep_cost=sum(REP_FIXED+(REP_COMM*rate/10 if t-s>=1 else 0) for s,r in active)
        global NEW_LIVE; NEW_LIVE=len(selling)*(rate+5)
        other=extra_cost(t, churches)
        cost=rep_cost+sum(other.values())
        cash+=rev-cost; cum_rev+=rev; cum_cost+=cost
        if cash<low: low=cash; lowm=LBL[t]
        rows.append(dict(m=LBL[t],reps=len(active),paying=round(sum(paying.values())),churches=round(churches),rev=round(rev),cost=round(cost),rep_cost=round(rep_cost),other={k:round(v) for k,v in other.items()},cash=round(cash)))
    last_loss=max([i for i,r in enumerate(rows) if r['rev']<r['cost']],default=-1)
    first_profit=LBL[last_loss+1] if last_loss+1<len(LBL) else 'after Oct 28'
    return dict(name=name,rows=rows,low=round(low),lowm=lowm,rev=round(cum_rev),cost=round(cum_cost),first_profit=first_profit)

NEW_LIVE=0
# Self-funded path, every city (founder 2026-10-13): four waves of city reps in 2027 and a national sales manager from
# April 2027 (R35,000 base, R6,000 travel, R100 per church the team brings live), who replaces the 2028 promotion of a
# rep to national team leader, so that rep keeps selling. Marketing adds R1,500 a month for each extra city opened.
CITY_OPEN={(2027,4):3,(2027,7):3,(2027,10):3}  # extra cities beyond the earlier plan, per wave
def self_cost(t,ch):
    y,m=MONTHS[t]
    c={'Founder salary':40000,'Founder travel':23000 if (y,m)>=(2027,1) else 8000,'Servers and tools':20000,'Accountant and admin':8000}
    c['Marketing']=10000+1500*sum(n for d,n in CITY_OPEN.items() if (y,m)>=d)
    c['Support']=(10000*max(1,int(ch//300))) if (y,m)>=(2027,7) else 0
    c['National sales manager']=(35000+6000+100*NEW_LIVE) if (y,m)>=(2027,4) else 0
    return c
self_h=[(0,'GP',1),(idx(2027,1),'GP',1),(idx(2027,1),'KZN',2),
        (idx(2027,4),'GP',1),(idx(2027,4),'WC',1),(idx(2027,4),'OT',1),            # Ekurhuleni, Cape Town, Bloemfontein
        (idx(2027,7),'EC',2),(idx(2027,7),'WC',1),(idx(2027,7),'LM',2),            # Gqeberha, East London, Cape Town 2, Polokwane, Mbombela
        (idx(2027,10),'OT',2),(idx(2027,10),'KZN',1),                              # Rustenburg/Mahikeng, Kimberley, Richards Bay
        (idx(2028,1),'GP',4),(idx(2028,1),'KZN',2),(idx(2028,7),'GP',3),(idx(2028,7),'KZN',1)]
S=run(self_h,self_cost,name="Self-funded")

def fund_cost(t,ch):
    y,m=MONTHS[t]
    c={'Founder salary':40000,'Founder travel':10000,'Regional leads':60000 if (y,m)>=(2027,2) else 0,
       'Product team':(120000 if (y,m)>=(2026,12) else 0)+(40000 if (y,m)>=(2027,1) else 0),
       'Onboarding and support':12000*(1+(1 if (y,m)>=(2027,2) else 0)+int(ch//300)),
       'Denominations and marketing':60000,'Servers and tools':30000,
       'Trust and compliance':150000 if (y,m) in [(2026,12),(2027,1),(2027,2)] else 0,
       'Accountant, office and admin':25000}
    return c
# Funded path, every city: the same city waves as the self-funded path, but Gauteng starts with 4 reps in November
# (North, South, East, West) and each later wave starts one quarter sooner; regional leads instead of a sales manager.
fund_h=[(0,'GP',4),(idx(2027,1),'KZN',2),(idx(2027,1),'WC',1),(idx(2027,1),'OT',1),
        (idx(2027,4),'EC',2),(idx(2027,4),'WC',1),(idx(2027,4),'LM',2),
        (idx(2027,7),'OT',2),(idx(2027,7),'KZN',1),
        (idx(2028,1),'GP',4),(idx(2028,1),'KZN',2),(idx(2028,7),'GP',3),(idx(2028,7),'KZN',1)]
Fd=run(fund_h,fund_cost,denom_from=idx(2027,4),denom_per=10,name="Funded")


# Path 3: funded, with offices and a full head-office team ("grow properly").
HIRE_KIT=20000  # laptop and phone per new office hire, once
def office_cost(t,ch):
    y,m=MONTHS[t]; c=fund_cost(t,ch)
    on=lambda yy,mm:(y,m)>=(yy,mm)
    c['Offices']=(40000 if on(2027,1) else 0)+(15000 if on(2027,3) else 0)+(6000 if on(2027,3) else 0)+(6000 if on(2027,5) else 0)
    c['Office fit-out and equipment']=(300000 if (y,m)==(2027,1) else 0)+(80000 if (y,m)==(2027,3) else 0)
    staff=[((2027,1),55000,'Head of finance and operations'),((2027,1),12000,'Office administrator'),((2027,2),40000,'Marketing manager'),((2027,2),30000,'Customer success lead'),((2027,3),18000,'HR and admin officer'),((2027,7),40000,'Product designer')]
    c['Head-office team']=sum(p for d,p,_ in staff if on(*d))
    starts=[d for d,_,_ in staff]+[(2026,12),(2026,12),(2027,1),(2027,2),(2027,2)]
    c['Laptops and phones']=HIRE_KIT*sum(1 for d in starts if d==(y,m))
    c['Insurance, legal and audit']=20000 if on(2027,1) else 0
    return c
res={}
for rate in (10,7,4,2):
  a=run(self_h,self_cost,name="S",rate=rate); b=run(fund_h,fund_cost,denom_from=idx(2027,4),denom_per=10,name="F",rate=rate)
  p=run(fund_h,office_cost,denom_from=idx(2027,4),denom_per=10,name="P",rate=rate)
  res[rate]=(a,b,p)
  print(rate,'OFFICES low',p['low'],p['lowm'],'prof',p['first_profit'],'paying',p['rows'][-1]['paying'],'spend',p['cost'])
  print(rate,'SELF low',a['low'],a['lowm'],'prof',a['first_profit'],'paying',a['rows'][-1]['paying'],'mrr',a['rows'][-1]['rev'],'| FUND low',b['low'],b['lowm'],'prof',b['first_profit'],'paying',b['rows'][-1]['paying'],'mrr',b['rows'][-1]['rev'],'spend',b['cost'])
json.dump({str(k):{'S':v[0],'F':v[1],'P':v[2]} for k,v in res.items()}|{'labels':LBL},open('out.json','w'))
