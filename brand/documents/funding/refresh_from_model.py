# Refresh the investor deck and business plan from the Excel model (founder 2026-10-21: "update and deck from it").
# Calculates Churpay-Financial-Model.xlsx (pip formulas engine), then rewrites only the number slides/sections of
# ../investor-deck-2026.src.html and ../business-plan-2026.src.html; the hand-written slides stay as they are.
# Run: python3 build_excel_model.py && python3 refresh_from_model.py && python3 ../build.py
import os, re, datetime, tempfile
import formulas
from openpyxl import load_workbook

HERE = os.path.dirname(os.path.abspath(__file__)); DOCS = os.path.dirname(HERE)
XLSX = os.path.join(HERE, "Churpay-Financial-Model.xlsx")
LOGO = '<span class="logo"><svg viewBox="0 0 1238.75 234"><use href="#cp-logo"/></svg></span>'

def evaluate(overrides=None):
    """calculate the workbook, optionally with changed Assumptions (label -> value), return a getter"""
    wb = load_workbook(XLSX); A = wb["Assumptions"]
    for r in range(1, A.max_row + 1):
        if overrides and A.cell(r, 1).value in overrides: A.cell(r, 2).value = overrides[A.cell(r, 1).value]
    path = os.path.join(tempfile.gettempdir(), "cp-model-eval.xlsx"); wb.save(path)
    sol = formulas.ExcelModel().loads(path).finish().calculate()
    name = os.path.basename(path)
    def g(sheet, cell):
        v = sol.get(f"'[{name}]{sheet.upper()}'!{cell}")
        v = v.value[0][0] if hasattr(v, "value") else v
        try: return float(v)
        except (TypeError, ValueError): return v
    return g, wb

g, wb = evaluate()
A = wb["Assumptions"]
inp = {A.cell(r, 1).value: A.cell(r, 2).value for r in range(1, A.max_row + 1) if A.cell(r, 1).value}
ws = wb["Monthly 4 a rep"]; ROW = {ws.cell(r, 1).value: r for r in range(1, ws.max_row + 1) if ws.cell(r, 1).value}
def col(t): from openpyxl.utils import get_column_letter as L; return L(3 + t)
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
LBL = [f"{MON[(10 + t) % 12]} {26 + (10 + t) // 12}" for t in range(36)]
def series(label, w=4, getter=None):
    getter = getter or g; return [getter(f"Monthly {w} a rep", f"{col(t)}{ROW[label]}") for t in range(36)]
def xdate(v): return (datetime.date(1899, 12, 30) + datetime.timedelta(days=v)).strftime("%b %y") if isinstance(v, float) else str(v)
def M(v): return ("−" if v < 0 else "") + f"R{abs(v) / 1e6:.1f}m"
def Rn(v): return ("−" if v < 0 else "") + f"R{abs(v):,.0f}"
def Nn(v): return f"{round(v):,}"

base = int(g("Scenarios", f"B{5 + int(inp['Scenario shown on Cover and Annual (1–4)'])}"))
pay = series("Paying churches"); live = series("Live churches"); reps = series("Reps employed")
rev = series("Revenue (after VAT)"); cash = series("Cash at the end of the month")
costs = [a + b for a, b in zip(series("Cost to serve churches (after VAT claimed)"), series("Operating costs (after VAT claimed)"))]
Q = [LBL.index(x) for x in ("Dec 26", "Mar 27", "Jun 27", "Sep 27", "Dec 27", "Mar 28", "Jun 28", "Oct 28", "Oct 29")]
SC = [(int(g("Scenarios", f"B{r}")), g("Scenarios", f"C{r}"), g("Scenarios", f"E{r}"), g("Scenarios", f"F{r}"), xdate(g("Scenarios", f"G{r}")), xdate(g("Scenarios", f"H{r}")), g("Scenarios", f"D{r}")) for r in range(6, 10)]
me = next(s for s in SC if s[0] == base)
pi = LBL.index(f"{MON[inp['Month the private round arrives'].month - 1]} {inp['Month the private round arrives'].year % 100}")
LOW_AFTER = {w: min(series("Cash at the end of the month", w)[pi:]) for w in (2, 4, 7, 10)}
UF = [(wb["Use of funds"].cell(r, 1).value, g("Use of funds", f"B{r}")) for r in range(5, 22) if wb["Use of funds"].cell(r, 1).value]
uf_total = next(v for k, v in UF if k == "Total planned"); raised = next(v for k, v in UF if k.startswith("Amount raised"))
uf_lines = [(k, v) for k, v in UF if v and k not in ("Total planned",) and not k.startswith("Amount raised") and not k.startswith("Left over")]
founder_after = g("Cap table", "D12"); investors_after = 1 - founder_after
raise_amt = inp["Amount raised"]; private = inp["Private round before the platform (s96(1)(g))"]; premoney = inp["Value before the raise (pre-money)" if "Value before the raise (pre-money)" in inp else "Value of Churpay before the raise (pre-money)"]
raise_m = inp["Month the money arrives"].strftime("%B %Y"); private_m = inp["Month the private round arrives"].strftime("%B %Y")
total_raise = raise_amt + private
rev28 = me[2]; pay28 = me[1]; low = me[3]; low_m = me[4]; prof = me[5]
fee, price_mix = inp["Giving-fee income per paying church, a month"], inp["Share of paying churches on Growth"]
sub = price_mix * inp["Growth plan, a month"] + (1 - price_mix) * inp["Church+ plan, a month"]
per_church = round(sub + fee, -1)
rep_cost = inp["Rep base pay and fuel, a month"] + base * inp["Rep commission per paying church won"]
payback = next(n for n in range(1, 24) if n * base * per_church >= rep_cost)
selfg, _ = evaluate({"Amount raised": 0, "Private round before the platform (s96(1)(g))": 0})
s_pay = selfg("Scenarios", f"C{5 + [2, 4, 7, 10].index(base) + 1}"); s_rev = selfg("Scenarios", f"E{5 + [2, 4, 7, 10].index(base) + 1}")
s_low = selfg("Scenarios", f"F{5 + [2, 4, 7, 10].index(base) + 1}"); s_prof = xdate(selfg("Scenarios", f"H{5 + [2, 4, 7, 10].index(base) + 1}"))
reps_end = int(round(max(reps)))
print(f"base {base} · {Nn(pay28)} paying Oct 28 · rev 2028 {M(rev28)} · low {M(low)} {low_m} · profitable {prof} · raise {M(total_raise)} · founder {founder_after:.1%}")

# ------------------------------------------------------------------ deck
def bars(points):  # (label, value text, share 0..1)
    out = []
    for k, txt, w in points:
        out.append(f'<div class="bar"><span class="k">{k}</span><div class="track"><div class="fill" style="width:{max(2, w * 96):.1f}%"></div></div><span class="v num">{txt}</span></div>')
    return '<div class="bars" style="margin-top:6px">' + "".join(out) + "</div>"

top = max(rev[i] * 12 for i in Q)
fin_bars = bars([(LBL[i], f"{M(rev[i] * 12)} · {Nn(pay[i])}", rev[i] * 12 / top) for i in Q])
uf_top = max(v for _, v in uf_lines)
uf_bars = bars([(k.replace(": extra reps (base pay and fuel)", ": extra reps"), f"{v / uf_total:.0%} · {M(v)}", v / uf_top) for k, v in sorted(uf_lines, key=lambda x: -x[1])])
sens_rows = "".join(
    f'<tr><td><b>{w} a month{" · base case" if w == base else " · target" if w == 10 else " · very slow" if w == 2 else ""}</b></td><td class="r num">{M(LOW_AFTER[w])}</td><td>{pf}</td><td class="r num">{Nn(p28)}</td><td class="r num">{M(r28)}</td></tr>'
    for w, p28, r28, lo, lom, pf, p29 in SC)
SENS_TABLE = (f'<div class="tbl-wrap"><table class="tbl"><thead><tr><th>Paying churches per rep a month</th><th class="r">Lowest cash from {LBL[pi]}</th><th>Profitable from</th>'
              f'<th class="r">Paying churches Oct 2028</th><th class="r">Revenue in 2028</th></tr></thead><tbody>{sens_rows}</tbody></table></div>')

def slide(eyebrow, html, n, warm=False):
    return f'<article class="slide {"warm" if warm else ""}"><div class="eyebrow">{eyebrow}</div>{html}<div class="foot">{LOGO}<span>{n}</span></div></article>'

deck_slides = {
    "Go to market": lambda n: slide("Go to market", f'''<h2>A rep in every city. Each wave opens when the last one sells.</h2>
<div class="tbl-wrap"><table class="tbl"><thead><tr><th>Wave</th><th>Cities with their own rep</th><th class="r">Reps</th></tr></thead><tbody>
<tr><td><b>Now · October 2026</b></td><td>Johannesburg, Soweto and the West Rand</td><td class="r num">1</td></tr>
<tr><td><b>Wave 1 · January 2027</b></td><td>Tshwane · Durban · Pietermaritzburg</td><td class="r num">4</td></tr>
<tr><td><b>Wave 2 · April 2027</b></td><td>Ekurhuleni · Cape Town · Bloemfontein</td><td class="r num">7</td></tr>
<tr><td><b>Wave 3 · July 2027</b></td><td>Gqeberha · East London · Cape Town · Polokwane · Mbombela</td><td class="r num">12</td></tr>
<tr><td><b>Wave 4 · October 2027</b></td><td>Rustenburg and Mahikeng · Kimberley · Richards Bay</td><td class="r num">15</td></tr>
<tr><td><b>With the raise · {raise_m}</b></td><td>Gauteng North, South, East and West sooner · a second Durban rep</td><td class="r num">+3</td></tr></tbody></table></div>
<div class="cols c2"><div class="card"><h3>A rep pays for themselves in {payback} months</h3><p>A rep costs about {Rn(rep_cost)} a month at {base} paying churches a month, each worth about {Rn(per_church)} a month. At the target of 10 it takes {next(m for m in range(1, 24) if m * 10 * per_church >= inp["Rep base pay and fuel, a month"] + 10 * inp["Rep commission per paying church won"])}.</p></div>
<div class="card"><h3>A national sales manager from April 2027</h3><p>Coaches the reps and opens denominations: one head office brings many congregations. Not counted in the numbers.</p></div></div>''', n),
    "Team": lambda n: slide("Team", f'''<h2>A founder who is the customer, and the team this round adds.</h2>
<div class="cols c3"><div class="card"><h3>Mzwakhe Mzizi · Founder and CEO</h3><p>Practising pastor and software developer. Built the whole platform and leads sales.</p></div>
<div class="card"><h3>Hiring with this round</h3><p>Two developers · two regional sales leads · onboarding and support · a national sales manager from April 2027.</p></div>
<div class="card"><h3>Sales</h3><p>{reps_end} Church Growth Partners by 2029. People with trust in the community: church administrators, deacons and treasurers.</p></div></div>''', n),
    "Offices": lambda n: slide("Offices", f'''<h2>Offices follow the churches.</h2>
<div class="cols c3"><div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-people"/></svg><h3>Today</h3><p>Reps work in their own city; the founder travels to every province; demos at the churches themselves.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-church"/></svg><h3>Johannesburg head office next</h3><p>About R67,000 a month with the provincial bases, plus R380,000 once for fit-out.</p></div>
<div class="card"><svg class="il sm" aria-hidden="true"><use href="#ob-coins"/></svg><h3>Paid by the churches, not this round</h3><p>Offices open when monthly income covers them, so every rand raised goes to selling and building.</p></div></div>''', n, warm=True),
    "Financial plan": lambda n: slide("Financial plan", f'''<h2>{Nn(pay28)} paying churches and {M(rev28)} of revenue in 2028.</h2>
{fin_bars}
<p class="fine" style="font-size:14px">Revenue a year at each month's rate · paying churches, at {base} paying churches per rep a month. After VAT and company tax. Profitable from {prof}. Lowest cash from {LBL[pi]}, when the private round arrives: {M(LOW_AFTER[base])}. Planning model, not a forecast.</p>''', n),
    "Use of funds": lambda n: slide("Use of funds", f'''<h2>Where the money goes in the 24 months after it arrives.</h2>
{uf_bars}
<p class="fine" style="font-size:14px">What the raise adds to the self-funded plan: {M(uf_total)} over 24 months. {M(raised)} is raised; the churches' income pays the rest.</p>''', n),
    "Sensitivity": lambda n: slide("Sensitivity", f'''<h2>If reps sell less, the money still lasts.</h2>
{SENS_TABLE}
<p class="fine" style="font-size:14px">Every row is the same plan with a different win rate. The first rep started on 1 October 2026; nothing is measured yet.</p>''', n),
    "The ask": lambda n: slide("The ask", f'''<h2>{M(total_raise)} for {investors_after:.0%} of Churpay.</h2>
<div class="cols c3"><div class="card"><div class="big"><b class="num">{M(private)}</b><span>{private_m}</span></div><p>A private round of up to 50 people who know Churpay: the bridge to the launch.</p></div>
<div class="card"><div class="big"><b class="num">{M(raise_amt)}</b><span>{raise_m}</span></div><p>On a regulated equity crowdfunding platform after the March 2027 launch, from R1,000 a share.</p></div>
<div class="card"><div class="big"><b class="num">{M(premoney)}</b><span>pre-money</span></div><p>Proposed: R1,000 a share. Terms to agree.</p></div></div>
<p class="lede" style="font-size:17px">Contact: Mzwakhe Mzizi · mzwakhe@churpay.com · churpay.com</p>''', n, warm=True),
}

deck_path = os.path.join(DOCS, "investor-deck-2026.src.html"); d = open(deck_path).read()
for eyebrow, make in deck_slides.items():
    pat = re.compile(r'<article class="slide[^"]*"><div class="eyebrow">' + re.escape(eyebrow) + r'</div>.*?<span>(\d+)</span></div></article>', re.S)
    m = pat.search(d)
    if not m: raise SystemExit(f"deck slide not found: {eyebrow}")
    d = d[:m.start()] + make(m.group(1)) + d[m.end():]
d = re.sub(r'(<p class="lede" style="margin-top:18px">)Raising .*?(</p>)',
           rf'\1Raising {M(total_raise)} to put a rep in every South African city, add a product team and reach {Nn(pay28)} paying churches by October 2028.\2', d, count=1, flags=re.S)
open(deck_path, "w").write(d)

# ------------------------------------------------------------------ business plan
plan_path = os.path.join(DOCS, "business-plan-2026.src.html"); p = open(plan_path).read()
def section(pid, html):
    global p
    pat = re.compile(r'(  <section id="' + pid + r'">\n).*?(\n  </section>)', re.S)
    if not pat.search(p): raise SystemExit(f"plan section not found: {pid}")
    p = pat.sub(lambda m: m.group(1) + html + m.group(2), p, count=1)

p = re.sub(r"We are raising R[\d.]+m to .*?(</p>)", rf"We are raising {M(total_raise)} to put a rep in every South African city and add a product team.\1", p, count=1, flags=re.S)
p = re.sub(r'<div class="card kpi"><span>Raising</span>.*?</div>\n      <div class="card kpi"><span>Paying churches, Oct 2028</span>.*?</div>\n      <div class="card kpi"><span>Revenue a year, Oct 2028</span>.*?</div>\n      <div class="card kpi"><span>Pays its own way from</span>.*?</div>',
           f'<div class="card kpi"><span>Raising</span><b class="num">{M(total_raise)}</b><em>for {investors_after:.0%}: {M(private)} private, then {M(raise_amt)}</em></div>\n'
           f'      <div class="card kpi"><span>Paying churches, Oct 2028</span><b class="num">{Nn(pay28)}</b><em>{Nn(live[LBL.index("Oct 28")])} live churches in all</em></div>\n'
           f'      <div class="card kpi"><span>Revenue in 2028</span><b class="num">{M(rev28)}</b><em>after VAT</em></div>\n'
           f'      <div class="card kpi"><span>Profitable from</span><b class="num">{prof}</b><em>lowest cash from {LBL[pi]}: {M(LOW_AFTER[base])}</em></div>', p, count=1, flags=re.S)
p = re.sub(r"<li><b>The raise buys speed:</b>.*?</li>",
           f"<li><b>The raise buys speed:</b> a rep in every city sooner, two developers, regional sales leads and onboarding. Offices open when the churches' income covers them.</li>", p, count=1, flags=re.S)
p = p.replace("All financial figures are a planning model on our own prices and the sales plan's rep target, not a forecast.",
              f"All financial figures come from the Excel model (Churpay-Financial-Model.xlsx), base case {base} paying churches per rep a month; a planning model, not a forecast.")
p = re.sub(r'<div class="card"><h3>Not VAT-registered</h3><p>.*?</p></div>',
           f'<div class="card"><h3>VAT from 2027</h3><p>Churpay is not VAT-registered yet. Registration is compulsory once turnover passes R1 million in 12 months, which the plan reaches in 2027; prices stay the same and Churpay keeps 15% less. Paystack\'s processing fee is charged to the church separately.</p></div>', p, count=1, flags=re.S)
p = p.replace("<div class=\"card\"><h3>About R1,280 a month per paying church</h3>", f"<div class=\"card\"><h3>About {Rn(per_church)} a month per paying church</h3>")

section("gtm", f'''    <h2>Go to market</h2>
    <p class="lead">Church Growth Partners (sales reps) sell church by church in their own city; the founder and a national sales manager open denominations. Each wave of cities opens when the reps already working average 7 paying churches a month.</p>
    <div class="card"><div class="tbl-wrap"><table class="tbl">
      <thead><tr><th>Wave</th><th>Cities with their own rep</th><th class="r">Reps</th></tr></thead>
      <tbody>
        <tr><td><b>Now · October 2026</b></td><td>Johannesburg, Soweto and the West Rand</td><td class="r num">1</td></tr>
        <tr><td><b>Wave 1 · January 2027</b></td><td>Tshwane · Durban · Pietermaritzburg</td><td class="r num">4</td></tr>
        <tr><td><b>Wave 2 · April 2027</b></td><td>Ekurhuleni · Cape Town · Bloemfontein</td><td class="r num">7</td></tr>
        <tr><td><b>Wave 3 · July 2027</b></td><td>Gqeberha · East London · Cape Town · Polokwane · Mbombela</td><td class="r num">12</td></tr>
        <tr><td><b>Wave 4 · October 2027</b></td><td>Rustenburg and Mahikeng · Kimberley · Richards Bay</td><td class="r num">15</td></tr>
        <tr><td><b>2028</b></td><td>Second and third reps in Gauteng and KwaZulu-Natal</td><td class="r num">25</td></tr>
        <tr><td><b>With the raise · {raise_m}</b></td><td>Gauteng North, South, East and West sooner · a second Durban rep</td><td class="r num">+3</td></tr>
      </tbody>
    </table></div></div>
    <div class="notes">
      <div><b>Rep economics.</b><span>A rep costs about {Rn(inp["Rep base pay and fuel, a month"])} a month in base pay and fuel plus {Rn(inp["Rep commission per paying church won"])} commission per paying church. At {base} paying churches a month a rep pays for themselves in {payback} months.</span></div>
      <div><b>Hiring signal.</b><span>A wave opens only when the reps already working average 7 paying churches a month.</span></div>
      <div><b>Denominations.</b><span>The national sales manager (from April 2027) works denomination head offices; those churches are not counted in the plan.</span></div>
    </div>''')

section("operations", f'''    <h2>Team and offices</h2>
    <div class="g2">
      <div class="card"><h3>Team</h3><div class="tbl-wrap"><table class="tbl">
        <thead><tr><th>Role</th><th>From</th><th class="r">Monthly cost</th></tr></thead>
        <tbody>
          <tr><td><b>Founder and CEO</b> · Mzwakhe Mzizi, pastor and developer</td><td>Now</td><td class="r num">{Rn(inp["Founder salary, a month"])}</td></tr>
          <tr><td>Church Growth Partners (sales reps)</td><td>{reps_end} by 2029</td><td class="r num">{Rn(inp["Rep base pay and fuel, a month"])} each + commission</td></tr>
          <tr><td>National sales manager</td><td>Apr 2027</td><td class="r num">{Rn(inp["National sales manager base and travel, a month"])}</td></tr>
          <tr><td>Support, one per 300 live churches</td><td>Jul 2027</td><td class="r num">{Rn(inp["Support person for every 300 live churches, a month"])} each</td></tr>
          <tr><td>Two developers <em>(with the raise)</em></td><td>{raise_m}</td><td class="r num">R160,000</td></tr>
          <tr><td>Two regional sales leads <em>(with the raise)</em></td><td>{raise_m}</td><td class="r num">R60,000</td></tr>
          <tr><td>Extra onboarding and support <em>(with the raise)</em></td><td>{raise_m}</td><td class="r num">R12,000</td></tr>
        </tbody>
      </table></div></div>
      <div class="card"><h3>Offices</h3><p>Reps work in their own city and the founder travels to every province; demos happen at the churches. A Johannesburg head office with provincial bases (about R67,000 a month and R380,000 once for fit-out) opens when the churches' income covers it, so this round goes to selling and building. The Excel model can switch the offices on to show their cost.</p></div>
    </div>''')

fin_rows = "".join(
    f'<tr><td><b>{LBL[i]}</b></td><td class="r num">{Nn(reps[i])}</td><td class="r num">{Nn(pay[i])}</td><td class="r num">{Nn(live[i])}</td><td class="r num">{Rn(rev[i])}</td><td class="r num">{Rn(costs[i])}</td><td class="r num">{M(cash[i])}</td></tr>' for i in Q)
annual = wb["Annual"]; yr = ["Nov–Dec 2026", "2027", "2028", "Jan–Oct 2029"]
def arow(label):
    r = next(r for r in range(5, 25) if annual.cell(r, 1).value == label)
    return "".join(f'<td class="r num">{M(g("Annual", f"{c}{r}"))}</td>' for c in "BCDE")
uf_rows = "".join(f'<tr><td><b>{k}</b></td><td class="r num">{M(v)}</td><td class="r num">{v / uf_total:.0%}</td></tr>' for k, v in sorted(uf_lines, key=lambda x: -x[1]))
section("financials", f'''    <h2>Financials</h2>
    <p class="lead">From the Excel model, base case {base} paying churches per rep a month. End of each quarter; revenue and costs are for that month, after VAT; cash includes the raise.</p>
    <div class="card"><div class="tbl-wrap"><table class="tbl">
      <thead><tr><th>Month</th><th class="r">Reps</th><th class="r">Paying churches</th><th class="r">All churches</th><th class="r">Revenue</th><th class="r">Costs</th><th class="r">Cash</th></tr></thead>
      <tbody>{fin_rows}</tbody>
    </table></div></div>
    <div class="card"><h3>By year</h3><div class="tbl-wrap"><table class="tbl"><thead><tr><th></th>{"".join(f'<th class="r">{y}</th>' for y in yr)}</tr></thead><tbody>
      <tr><td><b>Revenue</b></td>{arow("Revenue")}</tr><tr><td>EBITDA</td>{arow("EBITDA")}</tr><tr><td>Company tax</td>{arow("Company tax")}</tr><tr><td><b>Net profit</b></td>{arow("Net profit")}</tr><tr><td>Cash at the end</td>{arow("Cash at the end")}</tr>
    </tbody></table></div></div>
    <div class="g2">
      <div class="card"><h3>Use of funds, 24 months after the money arrives</h3><div class="tbl-wrap"><table class="tbl"><thead><tr><th>Area</th><th class="r">Spend</th><th class="r">Share</th></tr></thead><tbody>{uf_rows}<tr class="tot"><td><b>Total, 24 months</b></td><td class="r num"><b>{M(uf_total)}</b></td><td class="r num">100%</td></tr></tbody></table></div><p class="fine" style="margin-top:8px">{M(raised)} is raised; the churches' income pays the rest.</p></div>
      <div class="card"><h3>Compared with staying self-funded</h3><div class="tbl-wrap"><table class="tbl"><thead><tr><th></th><th class="r">Self-funded</th><th class="r">With this raise</th></tr></thead><tbody>
        <tr><td>Paying churches, Oct 2028</td><td class="r num">{Nn(s_pay)}</td><td class="r num"><b>{Nn(pay28)}</b></td></tr>
        <tr><td>Revenue in 2028</td><td class="r num">{M(s_rev)}</td><td class="r num"><b>{M(rev28)}</b></td></tr>
        <tr><td>Lowest cash</td><td class="r num">{M(s_low)}</td><td class="r num"><b>{M(min(cash))}</b></td></tr>
        <tr><td>Profitable from</td><td class="r num">{s_prof}</td><td class="r num"><b>{prof}</b></td></tr></tbody></table></div></div>
    </div>
    <div class="card"><h3>Sensitivity: if reps sell less</h3>{SENS_TABLE}</div>
    <div class="card"><h3>Assumptions</h3><ul>
      <li>A paying church brings about {Rn(per_church)} a month: {Rn(sub)} average subscription ({price_mix:.0%} Growth, {1 - price_mix:.0%} Church+) and {Rn(fee)} in giving fees. A free Starter church brings {Rn(inp["Giving-fee income per Starter church, a month"])} in fees. Regions outside Gauteng win 80–86% as many churches.</li>
      <li>A rep sells nothing in month 1, then {base} paying and {Nn(inp["Free Starter churches each selling rep adds a month"])} Starter churches a month. {inp["Churches that leave each month"]:.1%} of churches leave each month.</li>
      <li>VAT registration once turnover passes R1 million in 12 months, prices unchanged; company tax at 27% with losses carried forward.</li>
      <li>Placeholders still to confirm: the bank balance on 31 October 2026, the platform's fees, the cost of getting ready to list, and the valuation.</li>
    </ul></div>''')

section("ask", f'''    <h2>The ask</h2>
    <div class="card ask"><b class="big num">{M(total_raise)}</b><div><h3>For {investors_after:.0%} of Churpay · proposed pre-money valuation {M(premoney)} at R1,000 a share</h3><p>{M(private)} in a private round of up to 50 people in {private_m}, the bridge to the launch. {M(raise_amt)} on a regulated equity crowdfunding platform in {raise_m}, after the March 2027 launch. The founder keeps {founder_after:.0%}. Terms to agree.</p></div></div>
    <div class="g4">
      <div class="card kpi"><span>Milestone · {LBL[Q[3]]}</span><b class="num">{Nn(reps[Q[3]])} reps</b><em>across the waves</em></div>
      <div class="card kpi"><span>Milestone · Dec 2027</span><b class="num">{Nn(pay[Q[4]])}</b><em>paying churches</em></div>
      <div class="card kpi"><span>Milestone</span><b class="num">Profitable</b><em>from {prof}</em></div>
      <div class="card kpi"><span>Milestone · 2028</span><b class="num">{M(rev28)}</b><em>revenue in the year</em></div>
    </div>''')
p = p.replace("<td>Second tranche only on milestones; hiring follows each region's results; ride-alongs and coaching under 5 a month.</td>",
              "<td>Each wave of cities opens only when reps average 7 paying churches a month; the plan uses 4, below the target of 10; ride-alongs and coaching under 5 a month.</td>")
p = p.replace("<td>Three developers and a designer in the first months; a head of finance and operations; documented systems.</td>",
              "<td>Two developers with the raise, a national sales manager from April 2027, and documented systems and runbooks.</td>")
open(plan_path, "w").write(p)
print("deck and plan refreshed")
