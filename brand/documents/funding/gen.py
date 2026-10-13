import json, html
import os
HERE=os.path.dirname(os.path.abspath(__file__))
D=json.load(open(os.path.join(HERE,'out.json')))
L=D['labels']; S=D['10']['S']; F=D['10']['F']
def R(v,dec=0):
    neg=v<0; v=abs(v)
    s=f"R{v:,.0f}" if dec==0 else f"R{v:,.{dec}f}"
    return ("−" if neg else "")+s
def M(v): neg=v<0; v=abs(v)/1e6; return ("−" if neg else "")+f"R{v:.1f}m"
def num(n): return f"{n:,}"
q=["Dec 26","Mar 27","Jun 27","Sep 27","Dec 27","Mar 28","Jun 28","Oct 28"]
def row(X,lbl): return next(r for r in X['rows'] if r['m']==lbl)
# spend buckets funded + self over 24 months
def buckets(X):
    t={'Sales team (reps)':0}
    for r in X['rows']:
        t['Sales team (reps)']+=r['rep_cost']
        for k,v in r['other'].items(): t[k]=t.get(k,0)+v
    return t
FB=buckets(F); SB=buckets(S)
order=[('Sales team (reps)','Reps: R10,000 base + R3,000 fuel + commission. Every city with its own rep in four waves during 2027 (funded: 4 in Gauteng from November and each wave a quarter sooner); 4 more in Gauteng and 2 in KZN in Jan 2028, 3 and 1 in Jul 2028'),
('Product team','2 senior developers from December 2026 and 1 app and testing developer from January 2027. Today Churpay depends on the founder alone'),
('Onboarding and support','2 people moving churches in and answering calls, plus 1 for every 300 live churches'),
('Denominations and marketing','Conferences, denomination deals, pastor and treasurer events, online ads'),
('Regional leads','2 leads from February 2027 (Gauteng, and KZN with the Eastern Cape) so the founder is not on the road every week'),
('National sales manager','Self-funded: R35,000 base, R6,000 travel and R100 per church the team brings live, from April 2027'),
('Founder salary','R40,000 a month, the highest salary in the company'),
('Accountant, office and admin','Accountant, a small office, tools'),
('Servers and tools','Johannesburg servers, standby server, email, WhatsApp, app stores'),
('Trust and compliance','POPIA review, security testing and payment and legal advice (once, Dec 2026 to Feb 2027)'),
('Founder travel','Less travel than the self-funded plan; the leads visit churches')]
spend_rows="".join(f'<tr><td><b>{html.escape(k)}</b></td><td>{html.escape(d)}</td><td class="r num">{M(FB.get(k,0)) if FB.get(k,0) else "–"}</td><td class="r num">{M(SB.get(k,0)) if SB.get(k,0) else "–"}</td></tr>' for k,d in order)
ftot=sum(FB.values()); stot=sum(SB.values())
spend_rows+=f'<tr class="tot"><td><b>Total spend, 24 months</b></td><td>Most of it is paid by the churches the reps sign</td><td class="r num"><b>{M(ftot)}</b></td><td class="r num"><b>{M(stot)}</b></td></tr>'
spend_rows+=f'<tr><td><b>Revenue, 24 months</b></td><td>Subscriptions and the giver-paid fee per gift</td><td class="r num">{M(F["rev"])}</td><td class="r num">{M(S["rev"])}</td></tr>'
# compare
lf=F['rows'][-1]; ls=S['rows'][-1]
cmp=[('Reps in October 2028',str(ls['reps']),str(lf['reps'])),
('Product team','Founder only','Founder + 3 developers'),
('Paying churches, October 2028',num(ls['paying']),num(lf['paying'])),
('All live churches, October 2028',num(ls['churches']),num(lf['churches'])),
('Revenue a month, October 2028',R(ls['rev']),R(lf['rev'])),
('Revenue a year at that rate',M(ls['rev']*12),M(lf['rev']*12)),
('Lowest cash (money needed)',M(S['low'])+f' in {S["lowm"]}',M(F['low'])+f' in {F["lowm"]}'),
('Pays its own way from',S['first_profit'],F['first_profit']),
('Cash in the bank, October 2028',M(ls['cash']),M(lf['cash'])),
('Ownership','100% yours','15–25% sold')]
cmp_rows="".join(f'<tr><td>{a}</td><td class="r num">{b}</td><td class="r num"><b>{c}</b></td></tr>' for a,b,c in cmp)
# downside
names={'10':'10 a month · the target','7':'7 a month','4':'4 a month','2':'2 a month · very slow'}
down=""
for k in ['10','7','4','2']:
    a=D[k]['S']; b=D[k]['F']
    down+=f'<tr><td><b>{names[k]}</b></td><td class="r num">{M(a["low"])}</td><td>{a["first_profit"]}</td><td class="r num">{M(b["low"])}</td><td>{b["first_profit"]}</td><td class="r num">{num(b["rows"][-1]["paying"])}</td></tr>'
worst=abs(D['2']['F']['low']); ask=round(worst*1.15/5e5)*5e5
# quarterly
qr=""
for lbl in q:
    a=row(S,lbl); b=row(F,lbl)
    qr+=f'<tr><td><b>{lbl}</b></td><td class="r num">{a["reps"]}</td><td class="r num">{num(a["paying"])}</td><td class="r num">{M(a["cash"])}</td><td class="r num">{b["reps"]}</td><td class="r num">{num(b["paying"])}</td><td class="r num">{R(b["rev"])}</td><td class="r num">{R(b["cost"])}</td><td class="r num">{M(b["cash"])}</td></tr>'
# chart: cash both paths, rate 10 and funded rate 2 dashed
W,H,pl,pr,pt,pb=760,260,56,16,14,34
series=[('Funded · target',[r['cash'] for r in F['rows']],'var(--teal-deep)',''),('Self-funded · target',[r['cash'] for r in S['rows']],'var(--art)',''),('Funded · 2 a month',[r['cash'] for r in D['2']['F']['rows']],'var(--muted)','5 4')]
allv=[v for _,s,_,_ in series for v in s]; lo=min(allv); hi=max(allv)
lo=-6e6; hi=20e6
def X(i): return pl+(W-pl-pr)*i/(len(L)-1)
def Y(v): return pt+(H-pt-pb)*(hi-v)/(hi-lo)
grid=""
for v in [-5e6,0,5e6,10e6,15e6,20e6]:
    y=Y(v); grid+=f'<line x1="{pl}" x2="{W-pr}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--line)" stroke-width="{1.4 if v==0 else 1}"/><text x="{pl-8}" y="{y+4:.1f}" text-anchor="end" font-size="11" fill="var(--muted)">{M(v)}</text>'
for i,l in enumerate(L):
    if l.startswith(('Jan','Jul')) or i==0: grid+=f'<text x="{X(i):.1f}" y="{H-12}" text-anchor="middle" font-size="11" fill="var(--muted)">{l}</text>'
paths=""
for name,s,c,dash in series:
    d=" ".join(f"{'M' if i==0 else 'L'}{X(i):.1f},{Y(v):.1f}" for i,v in enumerate(s))
    paths+=f'<path d="{d}" fill="none" stroke="{c}" stroke-width="2.4" stroke-linejoin="round" {"stroke-dasharray="+chr(34)+dash+chr(34) if dash else ""}/>'
    paths+=f'<circle cx="{X(len(s)-1):.1f}" cy="{Y(s[-1]):.1f}" r="4" fill="{c}"/>'
legend="".join(f'<span><i style="background:{c}{";opacity:.7" if dash else ""}"></i>{n}</span>' for n,_,c,dash in series)
chart=f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Cash in the bank, month by month, for both paths" style="width:100%;height:auto;display:block">{grid}{paths}</svg><div class="legend">{legend}</div>'
out=open(os.path.join(HERE,'template.html')).read()
for k,v in dict(SPEND=spend_rows,CMP=cmp_rows,DOWN=down,QTR=qr,CHART=chart,ASK=M(ask),WORST=M(worst),FTOT=M(ftot),FREV=M(F['rev']),FPAY=num(lf['paying']),SPAY=num(ls['paying']),FRUN=M(lf['rev']*12),SRUN=M(ls['rev']*12),FLOW=M(abs(F['low'])),SLOW=M(abs(S['low'])),FLOWM=F['lowm'],SLOWS=M(abs(D['2']['S']['low']))).items():
    out=out.replace('{{'+k+'}}',v)
open(os.path.join(HERE,'..','funding-plan-2027.src.html'),'w').write(out)
print(M(ask),M(worst),M(ftot),M(F['rev']))
