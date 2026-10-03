# Writes ../investor-deck-2026.src.html and ../business-plan-2026.src.html from the model (run model.py first).
import os
from investor_numbers import *
OUT=os.path.join(HERE,'..')
last=P['rows'][-1]; ls=S['rows'][-1]
logo='<span class="logo"><svg viewBox="0 0 1238.75 234"><use href="#cp-logo"/></svg></span>'
def foot(n,note=''): return f'<div class="foot">{("<span>"+note+"</span>") if note else logo}<span>{n}</span></div>'
qrows=[(q,row(P,q)) for q in Q]
maxarr=max(r['rev'] for _,r in qrows)*12
bars="".join(f'<div class="bar"><span class="k">{q}</span><div class="track"><div class="fill" style="width:{r["rev"]*12/maxarr*96:.1f}%"></div></div><span class="v num">{M(r["rev"]*12)} · {N(r["paying"])}</span></div>' for q,r in qrows[1::1] if q in ("Mar 27","Jun 27","Sep 27","Dec 27","Mar 28","Jun 28","Oct 28"))
gmax=max(G.values())
usebars="".join(f'<div class="bar"><span class="k">{g}</span><div class="track"><div class="fill" style="width:{v/gmax*96:.1f}%"></div></div><span class="v num">{round(v/TOT*100)}% · {M(v)}</span></div>' for g,v in sorted(G.items(),key=lambda x:-x[1]))
sens="".join(f'<tr><td><b>{n}</b></td><td class="r num">{M(D[k]["P"]["low"])}</td><td>{D[k]["P"]["first_profit"]}</td><td class="r num">{N(D[k]["P"]["rows"][-1]["paying"])}</td><td class="r num">{M(D[k]["P"]["rows"][-1]["rev"]*12)}</td></tr>' for k,n in [('10','10 a month · target'),('7','7 a month'),('4','4 a month'),('2','2 a month · very slow')])
EQ=20; POST=ASK/EQ*100; PRE=POST-ASK

slides=[]
slides.append(('warm',f'''<div class="cover"><div>{logo}<div class="eyebrow">Investor presentation · October 2026</div>
<h1 style="margin-top:12px">Church giving and church admin, built for African churches.</h1>
<p class="lede" style="margin-top:18px">Raising {M(ASK)} to put a sales team in every major South African province, build a product team and open offices.</p></div>
<svg class="il" aria-hidden="true"><use href="#il-growth"/></svg></div>''',False))
slides.append(('',f'''<div class="eyebrow">The problem</div><h2>Churches run on cash, paper and trust.</h2>
<div class="cols c3">
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-coins"/></svg><h3>Giving is mostly cash</h3><p>Envelopes counted by hand after the service, banked days later. Members who do not carry cash cannot give at all.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-people"/></svg><h3>Records live in exercise books</h3><p>Members, visitors and children on paper and old phones. People fall through the cracks as a church grows.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-cert"/></svg><h3>Treasurers carry the risk</h3><p>No monthly report by fund, no Section 18A tax certificates, no proof for the council of where the money went.</p></div></div>
<p class="lede" style="font-size:17px">Global platforms are priced in dollars and built for American churches: no cash counting, no isiZulu or Sesotho, no 18A.</p>{foot(2)}''',True))
slides.append(('',f'''<div class="eyebrow">The product</div><h2>One system for giving and for running the church.</h2>
<div class="tour"><div class="shot-frame"><img class="shot" src="{{{{IMG:portal-home}}}}" alt="Church portal home"></div>
<div class="say"><div class="card"><h3>Members give in two taps</h3><p>Card or QR, to any fund, the fee shown before paying. Money settles in the church's own bank account.</p></div>
<div class="card"><h3>The church portal</h3><p>Finance, people and church life for the pastor, treasurer and administrator.</p></div>
<div class="card"><h3>Sundays at the building</h3><p>A kiosk for check-in, children's safety and two-person cash counts.</p></div></div></div>{foot(3)}''',True))
slides.append(('',f'''<div class="eyebrow">The product · live today</div><h2>Four parts, one set of records.</h2>
<div class="cols c4">
<div class="card"><img class="shot" style="max-height:170px;object-fit:cover;object-position:top" src="{{{{IMG:app-give}}}}" alt=""><h3 style="margin-top:12px">Member app</h3><p>iPhone and Android. English, isiZulu, Sesotho.</p></div>
<div class="card"><img class="shot" style="max-height:170px;object-fit:cover;object-position:top" src="{{{{IMG:portal-finance}}}}" alt=""><h3 style="margin-top:12px">Church portal</h3><p>Giving by fund, 18A, payroll, branches, people.</p></div>
<div class="card"><img class="shot" style="max-height:170px;object-fit:cover;object-position:top" src="{{{{IMG:kiosk}}}}" alt=""><h3 style="margin-top:12px">Kiosk</h3><p>Check-in, kids pickup codes, cash counts.</p></div>
<div class="card"><img class="shot" style="max-height:170px;object-fit:cover;object-position:top" src="{{{{IMG:pastors-app}}}}" alt=""><h3 style="margin-top:12px">Pastors app</h3><p>This Sunday, care, diary and finance on the phone.</p></div></div>{foot(4)}''',True))
slides.append(('warm',f'''<div class="eyebrow">Why we win</div><h2>We build what the big platforms don't.</h2>
<div class="cols c4">
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-coins"/></svg><h3>Cash and card together</h3><p>Two-person cash counts and approval before banking, in the same books as card giving.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-cert"/></svg><h3>South African compliance</h3><p>Section 18A certificates and the SARS IT3(d) file on every plan, POPIA, payroll tax.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-church"/></svg><h3>Branches and networks</h3><p>Multi-campus churches and denominations from one head office.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-people"/></svg><h3>Built by a pastor</h3><p>The founder is a practising pastor and the developer who built the platform.</p></div></div>{foot(5)}''',True))
slides.append(('',f'''<div class="eyebrow">Market</div><h2>53 million South African Christians. Gauteng first.</h2>
<div class="stats"><div><b class="num">62m</b><span>people in South Africa (Census 2022)</span></div><div><b class="num">85.3%</b><span>Christian (Census 2022)</span></div><div><b class="num">~50,000</b><span>congregations, our estimate*</span></div><div><b class="num">R1,280</b><span>revenue per paying church a month</span></div></div>
<p class="lede" style="font-size:17px">Every 1,000 paying churches is about R15m a year. Our plan reaches {N(last["paying"])} paying churches by October 2028: about 5% of our estimate of the market.</p>
<p class="fine">*No official count of congregations exists. Estimate: about one congregation per 1,000 Christians; independent churches alone number in the thousands.</p>{foot(6)}''',True))
slides.append(('',f'''<div class="eyebrow">Business model</div><h2>Free to start. Two ways we earn.</h2>
<div class="tbl-wrap"><table class="tbl"><thead><tr><th></th><th>Starter</th><th>Growth</th><th>Church+</th></tr></thead><tbody>
<tr><td><b>Subscription a month</b></td><td>R0</td><td>R499</td><td>R1,499</td></tr>
<tr><td><b>Fee per gift, paid by the giver</b></td><td>R2.50 + 1.5%</td><td>R2.50 + 1.25%</td><td>R2.50 + 1%</td></tr>
<tr><td><b>Includes</b></td><td>Giving, funds, QR, pledges, 18A</td><td>Recurring giving, cash counts, payroll, month-end summary</td><td>Lowest fee, governance, audit history</td></tr></tbody></table></div>
<div class="cols c2"><div class="card"><div class="big"><b class="num">R800</b><span>subscription</span></div><p>Average of 70% Growth and 30% Church+.</p></div><div class="card"><div class="big"><b class="num">R480</b><span>fees on giving</span></div><p>About R30,000 a month given online per church, at about 1.6%. Measured at our first paying church.</p></div></div>{foot(7)}''',True))
slides.append(('warm',f'''<div class="eyebrow">Where we are</div><h2>Built, live, and selling.</h2>
<div class="cols c3">
<div class="card"><h3>Live in both app stores</h3><p>Member app 1.0.7 on the App Store and Google Play. Apple approved in-app giving on iPhone in September 2026.</p></div>
<div class="card"><h3>First paying church</h3><p>Great Commission Church: 146 members on Growth, R10,000–R23,000 given online a month through Churpay.</p></div>
<div class="card"><h3>Money never held by us</h3><p>Paystack settles every gift into the church's own bank account.</p></div>
<div class="card"><h3>Full platform built</h3><p>Portal, kiosk, pastors app, CRM for reps, Johannesburg servers with a standby.</p></div>
<div class="card"><h3>Sales started</h3><p>First Church Growth Partner selling in Gauteng since September 2026, with a demo church and training.</p></div>
<div class="card"><h3>Low cost so far</h3><p>Built by the founder on own money. Every rand raised goes to growth.</p></div></div>{foot(8)}''',True))
slides.append(('',f'''<div class="eyebrow">Go to market</div><h2>Reps in every major province. Denominations on top.</h2>
<div class="tbl-wrap"><table class="tbl"><thead><tr><th>Where</th><th>Reps</th><th>From</th></tr></thead><tbody>
<tr><td><b>Gauteng</b> · North, South, East, West</td><td>4, then 8</td><td>November 2026; 4 more January 2028</td></tr>
<tr><td><b>KwaZulu-Natal</b> · Durban, Pietermaritzburg</td><td>2, then 4</td><td>January 2027</td></tr>
<tr><td><b>Eastern Cape</b> · Gqeberha, East London</td><td>2</td><td>March 2027</td></tr>
<tr><td><b>Western Cape; Limpopo and Mpumalanga</b></td><td>1 each</td><td>May 2027</td></tr></tbody></table></div>
<div class="cols c2"><div class="card"><h3>A rep pays for themselves in 2 months</h3><p>A rep costs about R19,000 a month and signs 10 paying churches a month: R12,800 of new monthly revenue every month.</p></div><div class="card"><h3>Denominations</h3><p>One head office brings many congregations. From April 2027, a dedicated budget for denomination deals.</p></div></div>{foot(9)}''',True))
slides.append(('',f'''<div class="eyebrow">Competition</div><h2>The local all-in-one with cash, 18A and local languages.</h2>
<div class="tbl-wrap"><table class="tbl"><thead><tr><th></th><th>Churpay</th><th>Global platforms<br><span style="font-weight:400">Pushpay, Planning Center, Tithe.ly</span></th><th>African platforms<br><span style="font-weight:400">Asoriba, ChurchPad, ChurchPlus</span></th></tr></thead><tbody>
<tr><td><b>Priced in rand, free start</b></td><td>Yes</td><td>Dollars</td><td>Partly</td></tr>
<tr><td><b>Cash counts and approval</b></td><td>Yes</td><td>No</td><td>Limited</td></tr>
<tr><td><b>Section 18A and IT3(d)</b></td><td>Yes</td><td>No</td><td>No</td></tr>
<tr><td><b>isiZulu and Sesotho</b></td><td>Yes</td><td>No</td><td>No</td></tr>
<tr><td><b>Kiosk, children's safety, payroll, branches</b></td><td>All</td><td>Some, extra cost</td><td>Some</td></tr></tbody></table></div>
<p class="fine">From our competitor review, June 2026. No South African church-giving platform of this scope was found.</p>{foot(10)}''',True))
slides.append(('',f'''<div class="eyebrow">Team</div><h2>A founder who is the customer, and the team we will hire.</h2>
<div class="cols c3"><div class="card"><h3>Mzwakhe Mzizi · Founder and CEO</h3><p>Practising pastor and software developer. Built the whole platform and leads sales.</p></div>
<div class="card"><h3>Hiring with this round</h3><p>3 developers and a product designer · head of finance and operations · marketing manager · customer success lead · HR and admin · 2 regional leads.</p></div>
<div class="card"><h3>Sales</h3><p>{last["reps"]} Church Growth Partners by 2028. People with trust in the community: church administrators, deacons and treasurers.</p></div></div>{foot(11)}''',True))
slides.append(('warm',f'''<div class="eyebrow">Offices</div><h2>A head office in Johannesburg. A base in each province.</h2>
<div class="cols c4"><div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-church"/></svg><h3>Johannesburg head office</h3><p>About 200 m² in Midrand, from January 2027. Product, finance, support and the Gauteng reps.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-church"/></svg><h3>Durban office</h3><p>From March 2027, for the KZN team and denomination meetings.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-people"/></svg><h3>Gqeberha and Cape Town</h3><p>Co-working desks from 2027 for the reps there.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-coins"/></svg><h3>About R67,000 a month</h3><p>All offices together, plus R380,000 once for furniture and fit-out.</p></div></div>{foot(12)}''',True))
slides.append(('',f'''<div class="eyebrow">Financial plan</div><h2>{N(last["paying"])} paying churches and {M(last["rev"]*12)} a year by October 2028.</h2>
<div class="bars" style="margin-top:6px">{bars}</div>
<p class="fine" style="font-size:14px">Revenue a year at each month's rate · paying churches. Lowest cash {M(P["low"])} in {P["lowm"]}; pays its own way from {P["first_profit"]}. Planning model, not a forecast.</p>{foot(13)}''',True))
slides.append(('',f'''<div class="eyebrow">Use of funds</div><h2>Where the money goes over 24 months.</h2>
<div class="bars" style="margin-top:6px">{usebars}</div>
<p class="fine" style="font-size:14px">Total spend {M(TOT)} over 24 months. Revenue of {M(P["rev"])} over the same period pays for most of it; the raise covers the gap until the churches carry the company.</p>{foot(14)}''',True))
slides.append(('',f'''<div class="eyebrow">Sensitivity</div><h2>If reps sell less, the money still lasts.</h2>
<div class="tbl-wrap"><table class="tbl"><thead><tr><th>Paying churches per rep a month</th><th class="r">Lowest cash</th><th>Pays its way from</th><th class="r">Paying churches Oct 2028</th><th class="r">Revenue a year Oct 2028</th></tr></thead><tbody>{sens}</tbody></table></div>
<p class="fine" style="font-size:14px">{M(ASK)} covers the slowest case ({M(worst)}) with a 15% margin.</p>{foot(15)}''',True))
slides.append(('warm',f'''<div class="eyebrow">The ask</div><h2>{M(ASK)} for up to {EQ}% of Churpay.</h2>
<div class="cols c3"><div class="card"><div class="big"><b class="num">{M(ASK/2)}</b><span>now</span></div><p>Gauteng 4 reps, KZN, developers, head office in Johannesburg.</p></div>
<div class="card"><div class="big"><b class="num">{M(ASK/2)}</b><span>on milestones</span></div><p>Released when reps average 7 paying churches a month and Churpay passes 500 paying churches.</p></div>
<div class="card"><div class="big"><b class="num">{M(PRE)}</b><span>pre-money</span></div><p>Proposed valuation at {EQ}%. Terms to agree.</p></div></div>
<p class="lede" style="font-size:17px">Contact: Mzwakhe Mzizi · mzwakhe@churpay.com · churpay.com</p>{foot(16)}''',True))
n=len(slides)
body="\n".join(f'<article class="slide {c}">{h}</article>' for c,h,_ in slides)
deck=open(os.path.join(HERE,'deck-template.html')).read().replace('{{SLIDES}}',body).replace('{{N}}',str(n))
open(os.path.join(OUT,'investor-deck-2026.src.html'),'w').write(deck)
print('deck slides',n)

# ---------------- business plan
qt="".join(f'<tr><td><b>{q}</b></td><td class="r num">{r["reps"]}</td><td class="r num">{N(r["paying"])}</td><td class="r num">{N(r["churches"])}</td><td class="r num">{R(r["rev"])}</td><td class="r num">{R(r["cost"])}</td><td class="r num">{M(r["cash"])}</td></tr>' for q,r in qrows)
uses="".join(f'<tr><td><b>{g}</b></td><td class="r num">{M(v)}</td><td class="r num">{round(v/TOT*100)}%</td></tr>' for g,v in sorted(G.items(),key=lambda x:-x[1]))+f'<tr class="tot"><td><b>Total, 24 months</b></td><td class="r num"><b>{M(TOT)}</b></td><td class="r num">100%</td></tr>'
cmp="".join(f'<tr><td>{a}</td><td class="r num">{b}</td><td class="r num"><b>{c}</b></td></tr>' for a,b,c in [
 ('Paying churches, Oct 2028',N(ls['paying']),N(last['paying'])),('Revenue a year, Oct 2028',M(ls['rev']*12),M(last['rev']*12)),
 ('Lowest cash',M(S['low']),M(P['low'])),('Pays its own way from',S['first_profit'],P['first_profit']),('Offices','None','Johannesburg, Durban, 2 co-working'),('Team besides reps','Founder','Founder + 11 staff')])
plan=open(os.path.join(HERE,'plan-template.html')).read()
for k,v in dict(ASK=M(ASK),HALF=M(ASK/2),PRE=M(PRE),EQ=str(EQ),WORST=M(worst),LOW=M(P['low']),LOWM=P['lowm'],PROFIT=P['first_profit'],PAY=N(last['paying']),CH=N(last['churches']),ARR=M(last['rev']*12),MRR=R(last['rev']),TOT=M(TOT),REV=M(P['rev']),CASH=M(last['cash']),QT=qt,USES=uses,SENS=sens,CMP=cmp,REPS=str(last['reps'])).items():
    plan=plan.replace('{{'+k+'}}',v)
open(os.path.join(OUT,'business-plan-2026.src.html'),'w').write(plan)
print('plan ok')
