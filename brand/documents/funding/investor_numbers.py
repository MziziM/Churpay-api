# Numbers for the investor deck and business plan, from out.json (run model.py first).
import json, os
HERE=os.path.dirname(os.path.abspath(__file__))
D=json.load(open(os.path.join(HERE,'out.json'))); L=D['labels']
def M(v): neg=v<0; v=abs(v)/1e6; return ("−" if neg else "")+f"R{v:.1f}m"
def R(v): neg=v<0; return ("−" if neg else "")+f"R{abs(v):,.0f}"
def N(n): return f"{n:,}"
P=D['10']['P']; S=D['10']['S']
def buckets(X,months=None):
    t={}
    rows=X['rows'] if months is None else X['rows'][:months]
    for r in rows:
        t['Sales team']=t.get('Sales team',0)+r['rep_cost']
        for k,v in r['other'].items(): t[k]=t.get(k,0)+v
    return t
B=buckets(P)
groups={'Sales team':['Sales team','Regional leads','Founder travel'],
 'Product and technology':['Product team','Servers and tools'],
 'Customer success':['Onboarding and support'],
 'Marketing and denominations':['Denominations and marketing'],
 'Offices and equipment':['Offices','Office fit-out and equipment','Laptops and phones'],
 'Head office and governance':['Head-office team','Founder salary','Accountant, office and admin','Insurance, legal and audit','Trust and compliance']}
G={g:sum(B.get(k,0) for k in ks) for g,ks in groups.items()}
TOT=sum(G.values())
worst=abs(D['2']['P']['low']); ASK=round(worst*1.15/1e6)*1e6
def row(X,lbl): return next(r for r in X['rows'] if r['m']==lbl)
Q=["Dec 26","Mar 27","Jun 27","Sep 27","Dec 27","Mar 28","Jun 28","Oct 28"]
if __name__=='__main__':
    print('ASK',M(ASK),'worst',M(worst),'target low',M(P['low']),P['lowm'],'profit',P['first_profit'])
    print('spend',M(TOT),{g:(M(v),round(v/TOT*100)) for g,v in G.items()})
    last=P['rows'][-1]; print('Oct28 paying',last['paying'],'churches',last['churches'],'mrr',R(last['rev']),'arr',M(last['rev']*12),'cash',M(last['cash']),'rev24',M(P['rev']))
    for k in ['10','7','4','2']: x=D[k]['P']; print(k,M(x['low']),x['lowm'],x['first_profit'],x['rows'][-1]['paying'])
