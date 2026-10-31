# Churpay financial model (founder 2026-10-21: "yes start with excel model", for GoGetta-standard due diligence).
# Builds Churpay-Financial-Model.xlsx with live formulas: Assumptions -> Reps -> four monthly sheets (one per
# win-rate scenario: P&L, VAT, tax, cash flow, balance sheet) -> Annual, Scenarios, Use of funds, Cap table, Actuals.
# Run: python3 build_excel_model.py, then recalc (the xlsx skill's scripts/recalc.py) before sending.
import datetime as dt
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter as L
from openpyxl.comments import Comment

OUT = "Churpay-Financial-Model.xlsx"
MONTHS = 36                      # Nov 2026 .. Oct 2029
START = dt.date(2026, 11, 1)
SCEN = [2, 4, 7, 10]             # paying churches won per selling rep per month
FIRST = 3                        # first month column (C)

F = "Arial"
f_norm = Font(name=F, size=10); f_bold = Font(name=F, size=10, bold=True)
f_in = Font(name=F, size=10, color="0000FF"); f_link = Font(name=F, size=10, color="008000")
f_title = Font(name=F, size=16, bold=True); f_h = Font(name=F, size=11, bold=True, color="FFFFFF")
f_note = Font(name=F, size=9, italic=True, color="595959")
fill_key = PatternFill("solid", fgColor="FFFF00"); fill_h = PatternFill("solid", fgColor="0B6E63")
fill_sec = PatternFill("solid", fgColor="E8F3F1"); fill_tot = PatternFill("solid", fgColor="F2F2F2")
thin = Side(style="thin", color="BFBFBF"); top = Border(top=thin)
R = '"R"#,##0;("R"#,##0);"-"'
N = '#,##0;(#,##0);"-"'
N1 = '#,##0.0;(#,##0.0);"-"'
P = '0.0%;(0.0%);"-"'
D = 'mmm yy'

wb = Workbook()

def head(ws, row, text, cols=6):
    for c in range(1, cols + 1):
        ws.cell(row, c).fill = fill_h
    ws.cell(row, 1, text).font = f_h

# ------------------------------------------------------------------ Assumptions
A = wb.active; A.title = "Assumptions"
A.column_dimensions["A"].width = 46; A.column_dimensions["B"].width = 16; A.column_dimensions["C"].width = 14
A.column_dimensions["D"].width = 90
A["A1"] = "Assumptions"; A["A1"].font = f_title
A["A2"] = "Blue = an input you can change · yellow = a key assumption to agree or check · black = a formula · green = a link to another sheet."
A["A2"].font = f_note
ref = {}
row = 4
def section(title):
    global row
    row += 1; head(A, row, title, 4)
    for c, t in ((2, "Value"), (3, "From"), (4, "Source and notes")):
        A.cell(row, c, t).font = f_h
    row += 1
def inp(key, label, value, fmt, note, key_assumption=False, start=None, formula=False):
    """one input row: value in B, optional start date in C"""
    global row
    A.cell(row, 1, label).font = f_norm
    c = A.cell(row, 2, value); c.number_format = fmt
    c.font = f_norm if formula else f_in
    if key_assumption: c.fill = fill_key
    if start is not None:
        s = A.cell(row, 3, start); s.number_format = D; s.font = f_in
        ref[key + "_from"] = f"Assumptions!$C${row}"
    A.cell(row, 4, note).font = f_note
    A.cell(row, 4).alignment = Alignment(wrap_text=True, vertical="top")
    ref[key] = f"Assumptions!$B${row}"
    row += 1

section("Starting point, 31 October 2026")
inp("start", "First month of the model", START, D, "The plan runs 36 months, November 2026 to October 2029.")
inp("open_cash", "Cash in the bank at the start", 50000, R, "PLACEHOLDER: enter the real bank balance from owner portal › Finance on 31 October 2026.", True)
inp("open_loan", "Loans owed at the start", 0, R, "From owner portal › Finance › Loans. Enter any founder or other loan still owed.", True)
inp("open_share", "Share capital at the start", 100, R, "100 ordinary shares held by Mzwakhe Mzizi (Company › Owners). Check the amount paid in with the accountant.")
inp("open_paying", "Paying churches at the start", 2, N, "Owner portal › Board, investor update 10 October 2026: 2 paying churches.")
inp("open_starter", "Free Starter churches at the start", 0, N, "Set to 0 to be careful; enter the live Starter churches that take gifts.")

section("Sales")
inp("scen", "Scenario shown on Cover and Annual (1–4)", 2, "0", "1 = 2, 2 = 4, 3 = 7, 4 = 10 paying churches won per selling rep a month (see Scenarios). Base case is 4: the plan stays conservative while the reps' target is 10.", True)
inp("ramp", "Months before a new rep's first win", 1, "0", "From the existing funding model: a rep sells from their second month.")
inp("starter_per", "Free Starter churches each selling rep adds a month", 5, N, "From the existing funding model (brand/documents/funding/model.py).")
inp("churn", "Churches that leave each month", 0.015, P, "1.5% a month, as in the growth and cost plans (the funding plan used 1%). No paying church has left yet, so this is a choice, not a measurement.", True)
inp("rep_fixed", "Rep base pay and fuel, a month", 13000, R, "From the existing funding model (base plus fuel).")
inp("commission", "Rep commission per paying church won", 600, R, "R6,000 commission and bonus at 10 paying churches a month (existing funding model).")

section("Prices and income per church")
inp("p_growth", "Growth plan, a month", 749, R, "churpay.com/pricing (from 28 Oct 2026; churches before then keep R499 to Apr 2027).")
inp("p_plus", "Church+ plan, a month", 2249, R, "churpay.com/pricing (from 28 Oct 2026; churches before then keep R1,499 to Apr 2027).")
inp("mix_growth", "Share of paying churches on Growth", 0.7, P, "Investor deck: average of 70% Growth and 30% Church+.", True)
inp("fee_paid", "Giving-fee income per paying church, a month", 0, R, "Members pay no fee on Growth and Church+ since 28 Oct 2026 (was about R480: R30,000 online a month at about 1.6%).", True)
inp("fee_starter", "Giving-fee income per Starter church, a month", 400, R, "From the existing funding model. CHECK: Starter churches are smaller; lower this if Board shows less.", True)
inp("give_growth", "Growth in giving per church, a year", 0.0, P, "0% to be careful; fees rise with giving without a new sale.")
inp("serve", "Cost to serve one live church, a month", 20, R, "Hosting, WhatsApp and AI. Investor deck: 98% gross margin on about R940 a church.")

section("Base team and running costs (self-funded plan)")
inp("founder_sal", "Founder salary, a month", 40000, R, "Existing funding model.", start=START)
inp("travel1", "Founder travel to December 2026, a month", 8000, R, "Existing funding model.")
inp("travel2", "Founder travel from the date shown, a month", 23000, R, "Founder leads every province by travel until December 2027.", start=dt.date(2027, 1, 1))
inp("servers", "Servers and tools, a month", 20000, R, "Google Cloud Johannesburg, standby, email, WhatsApp provider, AI.")
inp("accountant", "Accountant and admin, a month", 8000, R, "Existing funding model.")
inp("mkt_base", "Marketing, a month", 10000, R, "Existing funding model.")
inp("mkt_city", "Extra marketing for each new city, a month", 1500, R, "Existing funding model.")
inp("cities1", "New cities opened in wave 2", 3, N, "Strategic Plan 2027: Ekurhuleni, Cape Town, Bloemfontein.", start=dt.date(2027, 4, 1))
inp("cities2", "New cities opened in wave 3", 3, N, "Strategic Plan 2027: Gqeberha/East London, Polokwane, Mbombela.", start=dt.date(2027, 7, 1))
inp("cities3", "New cities opened in wave 4", 3, N, "Strategic Plan 2027: Rustenburg/Mahikeng, Kimberley, Richards Bay.", start=dt.date(2027, 10, 1))
inp("support", "Support person for every 300 live churches, a month", 10000, R, "Existing funding model; at least one from the date shown.", start=dt.date(2027, 7, 1))
inp("nsm", "National sales manager base and travel, a month", 41000, R, "Strategic Plan 2027: R35,000 base and R6,000 travel.", start=dt.date(2027, 4, 1))
inp("nsm_per", "Sales manager bonus per church the team brings live", 100, R, "Strategic Plan 2027.")

section("The raise")
inp("raise", "Amount raised", 6600000, R, "GoGetta lists raises of R1.5m–R10m. R6.0m for the plan plus R0.6m for oBasket (founder 2026-10-31: 'add to the raise'). Set to 0 to see the self-funded plan only.", True)
inp("raise_date", "Month the money arrives", dt.date(2027, 6, 1), D, "After the launch in March 2027 and a GoGetta campaign of about two months.", True)
inp("raise_fee", "Platform and placement fees, share of the raise", 0.05, P, "PLACEHOLDER: GoGetta does not publish its fees. Confirm with GoGetta.", True)
inp("raise_legal", "Lawyer, accountant and review before listing", 150000, R, "PLACEHOLDER: financial statements review, MOI change, offer documents. Get quotes.", True)
inp("premoney", "Value of Churpay before the raise (pre-money)", 22000000, R, "Share raise plan draft 1 example. NOT AGREED: needs a defensible basis before any offer.", True)
inp("price", "Price of one share", 1000, R, "Share raise plan: R1,000 a share.")
inp("private", "Private round before the platform (s96(1)(g))", 1000000, R, "Share raise plan route 1: up to 50 people, at most R1m in total, same price per share. The bridge that carries cash to the platform raise.", True)
inp("private_date", "Month the private round arrives", dt.date(2027, 1, 1), D, "Written offers to people who know Churpay, within six months; no adverts.", True)

section("oBasket: the offering basket that counts notes (paid by the raise)")
inp("ob_on", "oBasket in the plan, on?", 1, "0", "1 = on. Only when there is a raise. Card machines are not in the model: no prices until Paystack answers.", True)
inp("ob_proto_date", "Month the prototypes are built", dt.date(2027, 2, 1), D, "oBasket plan step 1: after the private round arrives in January 2027.")
inp("ob_proto", "Three prototype baskets, parts", 40500, R, "oBasket parts list 30 Oct 2026: about R13,500 each, expected.")
inp("ob_program", "The basket's program, design shop", 25000, R, "PLACEHOLDER: the parts list asks the design shop for a fixed quote.", True)
inp("ob_legal", "Lawyer's note on Churpay's FICA position", 15000, R, "PLACEHOLDER: oBasket plan, before selling.")
inp("ob_roll_from", "Earliest month baskets go to churches", dt.date(2027, 7, 1), D, "After the 3-month free pilot at Great Commission and the raise arriving.")
inp("ob_units", "Baskets in the first batch", 50, N, "oBasket plan: small batch of 50 with a moulded body.", True)
inp("ob_roll_months", "Months to place the first batch", 6, "0", "About 8 baskets a month.")
inp("ob_unit", "Cost of one basket in the batch of 50", 9000, R, "oBasket plan target R8,000–9,500.", True)
inp("ob_setup", "Set-up visit and training per basket", 950, R, "oBasket plan: the church kit's visit.")
inp("ob_sim", "SIM data per basket, a month", 50, R, "oBasket parts list.")
inp("ob_rent", "Rent a church pays per basket, a month", 499, R, "PROPOSED in the oBasket plan: R499 a month, 24 months, repairs and SIM included.", True)

section("Extra spending the raise pays for (switch each on with 1, off with 0)")
row_ex_start = row
EXTRAS = [  # key, label, monthly or one-off amount, earliest start, months it lasts (0 = ongoing), kind, on, use-of-funds group
    ("x_product", "Product team (two developers)", 160000, dt.date(2026, 12, 1), 0, "staff", 1, "Product and technology"),
    ("x_leads", "Regional sales leads", 60000, dt.date(2027, 2, 1), 0, "staff", 1, "Sales team"),
    ("x_onboard", "Extra onboarding and support", 12000, dt.date(2027, 2, 1), 0, "staff", 1, "Customer success"),
    ("x_mkt", "Denominations and marketing", 50000, START, 0, "other", 1, "Marketing and denominations"),
    ("x_servers", "Extra servers and tools", 10000, START, 0, "other", 1, "Product and technology"),
    ("x_trust", "Trust and compliance work (three months)", 150000, START, 3, "other", 1, "Governance and compliance"),
    ("x_admin", "Accountant, office and admin", 17000, START, 0, "other", 1, "Governance and compliance"),
    ("x_ins", "Insurance, legal and audit", 20000, START, 0, "other", 1, "Governance and compliance"),
    ("x_office", "Offices (Johannesburg head office and bases)", 67000, dt.date(2027, 1, 1), 0, "other", 0, "Offices"),
    ("x_hq", "Head-office team (finance, marketing, HR, design)", 195000, dt.date(2027, 1, 1), 0, "staff", 0, "Offices"),
]
A.cell(row, 1, "Line").font = f_bold; A.cell(row, 2, "A month").font = f_bold; A.cell(row, 3, "Earliest").font = f_bold
for c, t in ((5, "Months (0 = ongoing)"), (6, "Kind"), (7, "On?"), (8, "Use of funds group")):
    A.cell(row, c, t).font = f_bold
row += 1
extra_rows = {}
for key, label, amt, start, months, kind, on, group in EXTRAS:
    A.cell(row, 1, label).font = f_norm
    c = A.cell(row, 2, amt); c.number_format = R; c.font = f_in
    s = A.cell(row, 3, start); s.number_format = D; s.font = f_in
    A.cell(row, 5, months).font = f_in
    A.cell(row, 6, kind).font = f_in
    o = A.cell(row, 7, on); o.font = f_in; o.fill = fill_key
    A.cell(row, 8, group).font = f_norm
    extra_rows[key] = row
    row += 1
A.cell(row, 1, "Starts on the later of 'Earliest' and the month the money arrives. Amounts from the funding plan's funded path; offices and the head-office team are off by default for a R6m raise.").font = f_note
row += 1
inp("fitout_on", "Office fit-out and equipment (one-off), on?", 0, "0", "1 = buy it when the money arrives. Funding plan: R380,000.", True)
inp("fitout", "Office fit-out and equipment, amount", 380000, R, "Funding plan (offices path).")
inp("life", "Months equipment is written off over", 36, "0", "Straight line over three years.")

section("Tax")
inp("vat", "VAT rate", 0.15, P, "SARS.")
inp("vat_threshold", "Turnover that makes VAT registration compulsory (12 months)", 1000000, R, "SARS compulsory threshold is R1 million in 12 months. CHECK with the accountant: the threshold has been under review.", True)
inp("vat_incl", "Keep today's prices after VAT registration (1 = prices include VAT)", 1, "0", "1 = members and churches pay the same, Churpay keeps 15% less. 0 = add 15% on top.", True)
inp("vat_share", "Share of non-staff costs that carry VAT Churpay can claim", 0.8, P, "Salaries carry no VAT; most suppliers do. Estimate.")
inp("tax", "Company income tax rate", 0.27, P, "SARS company rate. Losses carry forward against later profits. Small business corporation rates may apply: ask the accountant.")
inp("open_re", "Retained earnings at the start (worked out)", None, R, "Cash less loans less share capital: assumes no other assets or debts at the start.", formula=True)
A[ref["open_re"].split("!")[1].replace("$", "")] = f"={ref['open_cash']}-{ref['open_loan']}-{ref['open_share']}"
A.freeze_panes = "A4"

# ------------------------------------------------------------------ Reps
RP = wb.create_sheet("Reps")
RP["A1"] = "Reps: when each starts selling"; RP["A1"].font = f_title
RP["A2"] = "Strategic Plan 2027 waves (Base) plus the reps the raise adds (Funded, which start when the money arrives). Add rows in blue; leave unused rows blank."
RP["A2"].font = f_note
hdr = ["Hired", "Region", "Reps", "Plan", "Region factor", "Starts (worked out)", "Cities"]
for i, h in enumerate(hdr, 1):
    c = RP.cell(4, i, h); c.font = f_h; c.fill = fill_h
for c, w in zip("ABCDEFG", (12, 10, 8, 10, 14, 18, 60)):
    RP.column_dimensions[c].width = w
REPS = [
    (dt.date(2026, 10, 1), "GP", 1, "Base", "Johannesburg, Soweto, West Rand (Sine, since 1 October)"),
    (dt.date(2027, 1, 1), "GP", 1, "Base", "Tshwane"), (dt.date(2027, 1, 1), "KZN", 2, "Base", "Durban, Pietermaritzburg"),
    (dt.date(2027, 4, 1), "GP", 1, "Base", "Ekurhuleni"), (dt.date(2027, 4, 1), "WC", 1, "Base", "Cape Town"), (dt.date(2027, 4, 1), "OT", 1, "Base", "Bloemfontein"),
    (dt.date(2027, 7, 1), "EC", 2, "Base", "Gqeberha, East London"), (dt.date(2027, 7, 1), "WC", 1, "Base", "Cape Town 2"), (dt.date(2027, 7, 1), "LM", 2, "Base", "Polokwane, Mbombela"),
    (dt.date(2027, 10, 1), "OT", 2, "Base", "Rustenburg/Mahikeng, Kimberley"), (dt.date(2027, 10, 1), "KZN", 1, "Base", "Richards Bay"),
    (dt.date(2028, 1, 1), "GP", 4, "Base", "Gauteng second reps"), (dt.date(2028, 1, 1), "KZN", 2, "Base", "KZN second reps"),
    (dt.date(2028, 7, 1), "GP", 3, "Base", "Gauteng third reps"), (dt.date(2028, 7, 1), "KZN", 1, "Base", "KZN"),
    (dt.date(2026, 11, 1), "GP", 2, "Funded", "Gauteng North/South/East/West sooner"), (dt.date(2026, 11, 1), "KZN", 1, "Funded", "Durban second rep sooner"),
]
REP_FIRST, REP_LAST = 5, 44
for i in range(REP_FIRST, REP_LAST + 1):
    r = REPS[i - REP_FIRST] if i - REP_FIRST < len(REPS) else None
    if r:
        RP.cell(i, 1, r[0]).number_format = D; RP.cell(i, 2, r[1]); RP.cell(i, 3, r[2]); RP.cell(i, 4, r[3]); RP.cell(i, 7, r[4])
    for c in (1, 2, 3, 4, 7):
        RP.cell(i, c).font = f_in
    RP.cell(i, 1).number_format = D
    RP.cell(i, 5, f'=IF(B{i}="","",IFERROR(INDEX($J$5:$J$10,MATCH(B{i},$I$5:$I$10,0)),1))').font = f_norm
    RP.cell(i, 6, f'=IF(A{i}="","",IF(D{i}="Funded",IF({ref["raise"]}>0,MAX(A{i},{ref["raise_date"]}),DATE(2100,1,1)),A{i}))').font = f_norm
    RP.cell(i, 6).number_format = D
for c, t in ((9, "Region"), (10, "Factor"), (11, "Why")):
    x = RP.cell(4, c, t); x.font = f_h; x.fill = fill_h
RP.column_dimensions["I"].width = 8; RP.column_dimensions["J"].width = 8; RP.column_dimensions["K"].width = 70
for i, (rg, fac, why) in enumerate([("GP", 1.0, "Gauteng, the measured base"), ("KZN", 0.86, "Existing funding model"), ("EC", 0.80, "Existing funding model"),
                                    ("WC", 0.85, "Existing funding model"), ("LM", 0.80, "Limpopo and Mpumalanga, existing funding model"), ("OT", 0.80, "Free State, North West, Northern Cape")], 5):
    RP.cell(i, 9, rg).font = f_in; RP.cell(i, 10, fac).font = f_in; RP.cell(i, 11, why).font = f_note
RP.cell(12, 9, "A region's factor scales the churches its reps win (smaller, lower-giving churches outside Gauteng).").font = f_note
# months each funded rep works inside the first 24 months after the money arrives (for Use of funds)
x = RP.cell(4, 8, "Months in first 24 (raise)"); x.font = f_h; x.fill = fill_h; RP.column_dimensions["H"].width = 14
for i in range(REP_FIRST, REP_LAST + 1):
    to = f"EDATE({ref['raise_date']},24)"
    RP.cell(i, 8, f'=IF(OR(A{i}="",D{i}<>"Funded",{ref["raise"]}<=0),0,MAX(0,(YEAR({to})-YEAR(F{i}))*12+MONTH({to})-MONTH(F{i})))').font = f_norm
RP.freeze_panes = "A5"
REPR = lambda c: f"Reps!${c}${REP_FIRST}:${c}${REP_LAST}"

# ------------------------------------------------------------------ monthly sheets
def col(t): return L(FIRST + t)
def month_sheet(name, wins):
    ws = wb.create_sheet(name)
    ws.column_dimensions["A"].width = 44; ws.column_dimensions["B"].width = 12
    for t in range(MONTHS):
        ws.column_dimensions[col(t)].width = 12
    ws["A1"] = f"Monthly plan: {wins} paying churches won per selling rep a month"; ws["A1"].font = f_title
    ws["A2"] = "Rand, as Churpay pays and is paid. Every month uses the same formulas; inputs live on Assumptions and Reps."; ws["A2"].font = f_note
    ws["A4"] = "Paying churches won per selling rep a month"; ws["A4"].font = f_bold
    w = ws["B4"]; w.value = f"=Scenarios!$B${SCEN_ROWS[wins]}"; w.font = f_link
    rows = {}
    r = [6]
    def line(key, label, fn, fmt=R, bold=False, total=False, font=None):
        rr = r[0]; rows[key] = rr; ws.cell(rr, 1, label).font = f_bold if bold else f_norm
        for t in range(MONTHS):
            c = ws.cell(rr, FIRST + t, fn(t, col(t), col(t - 1) if t else None))
            c.number_format = fmt; c.font = font or (f_bold if bold else f_norm)
            if total: c.fill = fill_tot; c.border = top
        if total: ws.cell(rr, 1).fill = fill_tot
        rows[key] = rr; r[0] += 1
        return rr
    def sec(label):
        r[0] += 1; ws.cell(r[0], 1, label).font = f_bold
        for c in range(1, FIRST + MONTHS):
            ws.cell(r[0], c).fill = fill_sec
        r[0] += 1
    a = ref
    # timeline
    line("date", "Month", lambda t, c, p: f"=EDATE({a['start']},{t})", D, bold=True)
    line("year", "Calendar year", lambda t, c, p: f"=YEAR({c}{rows['date']})", "0")
    sec("Sales")
    d = lambda c: f"{c}${rows['date']}"
    line("reps", "Reps employed", lambda t, c, p: f"=SUMIFS({REPR('C')},{REPR('F')},\"<=\"&{d(c)})", N)
    line("sell", "Reps selling (weighted by region)", lambda t, c, p: f"=SUMPRODUCT(({REPR('F')}<=EDATE({d(c)},-{a['ramp']}))*({REPR('A')}<>\"\")*{REPR('C')},{REPR('E')})", N1)
    line("new_paid", "New paying churches won", lambda t, c, p: f"={c}{rows['sell']}*$B$4", N1)
    line("paying", "Paying churches", lambda t, c, p: f"={(a['open_paying']) if t == 0 else p + str(rows['paying'])}*(1-{a['churn']})+{c}{rows['new_paid']}", N, bold=True)
    line("new_starter", "New free Starter churches", lambda t, c, p: f"={c}{rows['sell']}*{a['starter_per']}", N1)
    line("starter", "Free Starter churches", lambda t, c, p: f"={(a['open_starter']) if t == 0 else p + str(rows['starter'])}*(1-{a['churn']})+{c}{rows['new_starter']}", N)
    line("live", "Live churches", lambda t, c, p: f"={c}{rows['paying']}+{c}{rows['starter']}", N, bold=True)
    line("new_live", "Churches brought live this month", lambda t, c, p: f"={c}{rows['new_paid']}+{c}{rows['new_starter']}", N1)
    ob_go = f"AND({a['ob_on']}=1,{a['raise']}>0)"
    ob_st = f"MAX({a['ob_roll_from']},{a['raise_date']})"
    line("ob_new", "oBaskets placed this month", lambda t, c, p: f"=IF(AND({ob_go},{d(c)}>={ob_st},{d(c)}<EDATE({ob_st},{a['ob_roll_months']})),{a['ob_units']}/{a['ob_roll_months']},0)", N1)
    line("ob_out", "oBaskets rented to churches", lambda t, c, p: f"={'' if t == 0 else p + str(rows['ob_out']) + '+'}{c}{rows['ob_new']}", N)
    sec("What customers pay (before VAT is taken out)")
    line("sub", "Subscriptions", lambda t, c, p: f"={c}{rows['paying']}*({a['mix_growth']}*{a['p_growth']}+(1-{a['mix_growth']})*{a['p_plus']})")
    line("fees", "Giving fees (paid by the giver)", lambda t, c, p: f"=({c}{rows['paying']}*{a['fee_paid']}+{c}{rows['starter']}*{a['fee_starter']})*(1+{a['give_growth']})^({t}/12)")
    line("ob_rentin", "oBasket rent", lambda t, c, p: f"={c}{rows['ob_out']}*{a['ob_rent']}")
    line("gross", "Total paid by customers", lambda t, c, p: f"={c}{rows['sub']}+{c}{rows['fees']}+{c}{rows['ob_rentin']}", bold=True, total=True)
    sec("VAT")
    def trailing(t, c, p):
        lo = col(max(0, t - 11)); return f"=SUM({lo}{rows['gross']}:{c}{rows['gross']})"
    line("trail", "Turnover over the last 12 months", trailing)
    line("vatreg", "VAT registered (1 = yes)", lambda t, c, p: "=0" if t == 0 else f"=IF({p}{rows['vatreg']}=1,1,IF({p}{rows['trail']}>{a['vat_threshold']},1,0))", "0")
    line("rev", "Revenue (after VAT)", lambda t, c, p: f"=IF({c}{rows['vatreg']}=1,IF({a['vat_incl']}=1,{c}{rows['gross']}/(1+{a['vat']}),{c}{rows['gross']}),{c}{rows['gross']})", bold=True)
    line("outvat", "VAT charged to customers", lambda t, c, p: f"=IF({c}{rows['vatreg']}=1,IF({a['vat_incl']}=1,{c}{rows['gross']}-{c}{rows['rev']},{c}{rows['gross']}*{a['vat']}),0)")
    sec("Staff costs (no VAT)")
    staff = []
    staff.append(line("c_reps", "Reps: base pay and fuel", lambda t, c, p: f"={c}{rows['reps']}*{a['rep_fixed']}"))
    staff.append(line("c_comm", "Reps: commission", lambda t, c, p: f"={c}{rows['new_paid']}*{a['commission']}"))
    staff.append(line("c_nsm", "National sales manager", lambda t, c, p: f"=IF({d(c)}>={a['nsm_from']},{a['nsm']}+{a['nsm_per']}*{c}{rows['new_live']},0)"))
    staff.append(line("c_founder", "Founder salary", lambda t, c, p: f"=IF({d(c)}>={a['founder_sal_from']},{a['founder_sal']},0)"))
    staff.append(line("c_support", "Support", lambda t, c, p: f"=IF({d(c)}>={a['support_from']},{a['support']}*MAX(1,INT({c}{rows['live']}/300)),0)"))
    def extra(key):
        er = extra_rows[key]
        def fn(t, c, p):
            st = f"MAX(Assumptions!$C${er},{a['raise_date']})"
            return (f"=IF(AND(Assumptions!$G${er}=1,{a['raise']}>0,{d(c)}>={st},OR(Assumptions!$E${er}=0,{d(c)}<EDATE({st},Assumptions!$E${er}))),Assumptions!$B${er},0)")
        return fn
    for key, label, *_rest in EXTRAS:
        if _rest[3] == "staff":
            staff.append(line(key, label + " (raise)", extra(key)))
    line("staff", "Total staff costs", lambda t, c, p: "=" + "+".join(f"{c}{x}" for x in staff), bold=True, total=True)
    sec("Other costs (as paid, with VAT where suppliers charge it)")
    other = []
    other.append(line("c_serve", "Cost to serve churches", lambda t, c, p: f"={c}{rows['live']}*{a['serve']}"))
    other.append(line("c_travel", "Founder travel", lambda t, c, p: f"=IF({d(c)}>={a['travel2_from']},{a['travel2']},{a['travel1']})"))
    other.append(line("c_servers", "Servers and tools", lambda t, c, p: f"={a['servers']}"))
    other.append(line("c_acc", "Accountant and admin", lambda t, c, p: f"={a['accountant']}"))
    other.append(line("c_mkt", "Marketing", lambda t, c, p: f"={a['mkt_base']}+{a['mkt_city']}*(({d(c)}>={a['cities1_from']})*{a['cities1']}+({d(c)}>={a['cities2_from']})*{a['cities2']}+({d(c)}>={a['cities3_from']})*{a['cities3']})"))
    other.append(line("c_ob", "oBasket: prototypes, program, lawyer, set-up and SIM (raise)", lambda t, c, p: f"=IF({ob_go},IF({d(c)}={a['ob_proto_date']},{a['ob_proto']}+{a['ob_program']}+{a['ob_legal']},0)+{c}{rows['ob_new']}*{a['ob_setup']}+{c}{rows['ob_out']}*{a['ob_sim']},0)"))
    for key, label, *_rest in EXTRAS:
        if _rest[3] == "other":
            other.append(line(key, label + " (raise)", extra(key)))
    line("other", "Total other costs", lambda t, c, p: "=" + "+".join(f"{c}{x}" for x in other), bold=True, total=True)
    line("invat_o", "Less VAT claimed back on other costs", lambda t, c, p: f"=IF({c}{rows['vatreg']}=1,{c}{rows['other']}*{a['vat_share']}*{a['vat']}/(1+{a['vat']}),0)")
    sec("Profit and loss")
    line("pl_rev", "Revenue", lambda t, c, p: f"={c}{rows['rev']}", bold=True)
    line("pl_cos", "Cost to serve churches (after VAT claimed)", lambda t, c, p: f"={c}{rows['c_serve']}*(1-IF({c}{rows['vatreg']}=1,{a['vat_share']}*{a['vat']}/(1+{a['vat']}),0))")
    line("gp", "Gross profit", lambda t, c, p: f"={c}{rows['pl_rev']}-{c}{rows['pl_cos']}", total=True)
    line("gm", "Gross margin", lambda t, c, p: f"=IF({c}{rows['pl_rev']}=0,0,{c}{rows['gp']}/{c}{rows['pl_rev']})", P)
    line("pl_opex", "Operating costs (after VAT claimed)", lambda t, c, p: f"={c}{rows['staff']}+{c}{rows['other']}-{c}{rows['invat_o']}-{c}{rows['pl_cos']}")
    line("ebitda", "EBITDA", lambda t, c, p: f"={c}{rows['gp']}-{c}{rows['pl_opex']}", bold=True, total=True)
    line("ob_capex", "oBaskets bought (as paid)", lambda t, c, p: f"={c}{rows['ob_new']}*{a['ob_unit']}")
    line("capex", "Equipment bought (as paid)", lambda t, c, p: f"=IF(AND({a['fitout_on']}=1,{a['raise']}>0,{d(c)}={a['raise_date']}),{a['fitout']},0)+{c}{rows['ob_capex']}")
    line("invat_c", "VAT claimed back on equipment", lambda t, c, p: f"=IF({c}{rows['vatreg']}=1,{c}{rows['capex']}*{a['vat']}/(1+{a['vat']}),0)")
    line("capex_net", "Equipment cost after VAT", lambda t, c, p: f"={c}{rows['capex']}-{c}{rows['invat_c']}")
    def dep(t, c, p):  # equipment bought in the last `life` months, written off evenly
        return (f"=SUMIFS(${col(0)}{rows['capex_net']}:{c}{rows['capex_net']},${col(0)}{rows['date']}:{c}{rows['date']},"
                f"\">\"&EDATE({c}{rows['date']},-{a['life']}))/{a['life']}")
    line("dep", "Depreciation", dep)
    line("ebit", "Operating profit (EBIT)", lambda t, c, p: f"={c}{rows['ebitda']}-{c}{rows['dep']}", total=True)
    line("cum_ebt", "Profit to date (losses carried forward)", lambda t, c, p: f"={'' if t == 0 else p + str(rows['cum_ebt']) + '+'}{c}{rows['ebit']}")
    line("tax", "Company tax", lambda t, c, p: f"=MAX(0,{a['tax']}*MAX(0,{c}{rows['cum_ebt']})-{'0' if t == 0 else 'SUM($' + col(0) + str(r[0]) + ':' + p + str(r[0]) + ')'})")
    line("np", "Net profit", lambda t, c, p: f"={c}{rows['ebit']}-{c}{rows['tax']}", bold=True, total=True)
    line("prof_from", "Profitable from here on (1 = yes)", lambda t, c, p: f"=IF(AND({c}{rows['ebitda']}>=0,{'TRUE' if t == MONTHS - 1 else col(t + 1) + str(r[0]) + '=1'}),1,0)", "0")
    sec("Cash flow")
    line("cf_in", "Received from customers", lambda t, c, p: f"={c}{rows['rev']}+{c}{rows['outvat']}")
    line("cf_staff", "Paid to staff", lambda t, c, p: f"=-{c}{rows['staff']}")
    line("cf_other", "Paid to suppliers", lambda t, c, p: f"=-{c}{rows['other']}")
    line("vat_net", "VAT owed to SARS for the month", lambda t, c, p: f"={c}{rows['outvat']}-{c}{rows['invat_o']}-{c}{rows['invat_c']}", font=f_note)
    line("cf_vat", "VAT paid to SARS (a month later)", lambda t, c, p: "=0" if t == 0 else f"=-{p}{rows['vat_net']}")
    line("cf_tax", "Company tax paid", lambda t, c, p: f"=-{c}{rows['tax']}")
    line("cf_capex", "Equipment paid", lambda t, c, p: f"=-{c}{rows['capex']}")
    line("cf_raise", "Money raised", lambda t, c, p: f"=IF({d(c)}={a['raise_date']},{a['raise']},0)+IF({d(c)}={a['private_date']},{a['private']},0)")
    line("cf_rcost", "Costs of raising", lambda t, c, p: f"=IF(AND({a['raise']}>0,{d(c)}={a['raise_date']}),-({a['raise']}*{a['raise_fee']}+{a['raise_legal']}),0)")
    line("cf_net", "Net cash flow", lambda t, c, p: "=SUM(" + f"{c}{rows['cf_in']}:{c}{rows['cf_rcost']})-{c}{rows['vat_net']}", total=True)
    line("cash_open", "Cash at the start of the month", lambda t, c, p: f"={a['open_cash']}" if t == 0 else f"={p}{r[0] + 1}")
    line("cash", "Cash at the end of the month", lambda t, c, p: f"={c}{rows['cash_open']}+{c}{rows['cf_net']}", bold=True, total=True)
    sec("Balance sheet, end of the month")
    line("bs_cash", "Cash", lambda t, c, p: f"={c}{rows['cash']}")
    line("bs_eq", "Equipment after depreciation", lambda t, c, p: f"=SUM(${col(0)}{rows['capex_net']}:{c}{rows['capex_net']})-SUM(${col(0)}{rows['dep']}:{c}{rows['dep']})")
    line("bs_assets", "Total assets", lambda t, c, p: f"={c}{rows['bs_cash']}+{c}{rows['bs_eq']}", total=True)
    line("bs_vat", "VAT owed to SARS", lambda t, c, p: f"={c}{rows['vat_net']}")
    line("bs_loan", "Loans", lambda t, c, p: f"={a['open_loan']}")
    line("bs_liab", "Total liabilities", lambda t, c, p: f"={c}{rows['bs_vat']}+{c}{rows['bs_loan']}", total=True)
    line("bs_share", "Share capital and premium", lambda t, c, p: f"={a['open_share']}+SUM(${col(0)}{rows['cf_raise']}:{c}{rows['cf_raise']})+SUM(${col(0)}{rows['cf_rcost']}:{c}{rows['cf_rcost']})")
    line("bs_re", "Retained earnings", lambda t, c, p: f"={a['open_re']}+SUM(${col(0)}{rows['np']}:{c}{rows['np']})")
    line("bs_equity", "Total equity", lambda t, c, p: f"={c}{rows['bs_share']}+{c}{rows['bs_re']}", total=True)
    line("bs_check", "Check: assets less liabilities less equity (must be 0)", lambda t, c, p: f"=ROUND({c}{rows['bs_assets']}-{c}{rows['bs_liab']}-{c}{rows['bs_equity']},2)", R, font=f_note)
    ws.freeze_panes = ws.cell(rows["date"] + 1, FIRST)
    return ws, rows

# Scenarios sheet first (monthly sheets link to its win-rate cells)
SC = wb.create_sheet("Scenarios")
SCEN_ROWS = {w: 6 + i for i, w in enumerate(SCEN)}
SHEETS = {w: f"Monthly {w} a rep" for w in SCEN}
built = {}
for w in SCEN:
    built[w] = month_sheet(SHEETS[w], w)
rows = built[SCEN[0]][1]  # identical layout in every monthly sheet
last = col(MONTHS - 1); first = col(0)
def rng(w, key): return f"'{SHEETS[w]}'!${first}${rows[key]}:${last}${rows[key]}"
def at(w, key, date_expr): return f"INDEX({rng(w, key)},MATCH({date_expr},{rng(w, 'date')},0))"
def pick(expr_by_w):  # CHOOSE across scenarios with the selected one
    return "CHOOSE(" + ref["scen"] + "," + ",".join(expr_by_w(w) for w in SCEN) + ")"

SC["A1"] = "Scenarios: how many paying churches a rep wins"; SC["A1"].font = f_title
SC["A2"] = "Each row runs the whole plan with that win rate (its own Monthly sheet). Change the blue win rates to test others."; SC["A2"].font = f_note
cols = ["Scenario", "Won per rep a month", "Paying churches Oct 2028", "Paying churches Oct 2029", "Revenue 2028", "Lowest cash", "Lowest cash in", "Profitable from", "Cash Oct 2029", "Raise needed to stay above R0"]
for i, h in enumerate(cols, 1):
    c = SC.cell(5, i, h); c.font = f_h; c.fill = fill_h; c.alignment = Alignment(wrap_text=True)
for c, wd in zip("ABCDEFGHIJ", (12, 12, 14, 14, 16, 16, 14, 14, 16, 18)):
    SC.column_dimensions[c].width = wd
oct28 = "DATE(2028,10,1)"; oct29 = "DATE(2029,10,1)"
for i, w in enumerate(SCEN):
    rr = SCEN_ROWS[w]
    SC.cell(rr, 1, f"{i + 1}").font = f_norm
    b = SC.cell(rr, 2, w); b.font = f_in; b.fill = fill_key
    SC.cell(rr, 3, f"={at(w, 'paying', oct28)}").number_format = N
    SC.cell(rr, 4, f"={at(w, 'paying', oct29)}").number_format = N
    SC.cell(rr, 5, f"=SUMIFS({rng(w, 'rev')},{rng(w, 'year')},2028)").number_format = R
    SC.cell(rr, 6, f"=MIN({rng(w, 'cash')})").number_format = R
    g = SC.cell(rr, 7, f"=INDEX({rng(w, 'date')},MATCH(MIN({rng(w, 'cash')}),{rng(w, 'cash')},0))"); g.number_format = D
    h = SC.cell(rr, 8, f"=IFERROR(INDEX({rng(w, 'date')},MATCH(1,{rng(w, 'prof_from')},0)),\"Not by Oct 2029\")"); h.number_format = D
    SC.cell(rr, 9, f"={at(w, 'cash', oct29)}").number_format = R
    SC.cell(rr, 10, f"=MAX(0,-MIN({rng(w, 'cash')}))").number_format = R
    for cc in range(3, 11):
        SC.cell(rr, cc).font = f_link
SC.cell(11, 1, "'Raise needed to stay above R0' is how far cash would fall below zero with the raise as set on Assumptions: a figure above R0 means the plan needs more money or a slower pace.").font = f_note
SC.cell(12, 1, "Reps' target is 10 a month; Sine's first five weeks gave 7 demos and no win yet (CRM, 20 October 2026). Base case: 4.").font = f_note

# ------------------------------------------------------------------ Annual
AN = wb.create_sheet("Annual", 0)  # temporary position, reordered below
AN["A1"] = "Annual summary"; AN["A1"].font = f_title
AN["A2"] = "=\"Scenario \"&" + ref["scen"] + "&\": \"&INDEX(Scenarios!$B$6:$B$9," + ref["scen"] + ")&\" paying churches won per selling rep a month. Change it on Assumptions.\""
AN["A2"].font = f_note
years = [("Nov–Dec 2026", 2026), ("2027", 2027), ("2028", 2028), ("Jan–Oct 2029", 2029)]
AN.column_dimensions["A"].width = 44
for i, (lbl, y) in enumerate(years):
    c = AN.cell(4, 2 + i, lbl); c.font = f_h; c.fill = fill_h; c.alignment = Alignment(horizontal="right")
    AN.column_dimensions[L(2 + i)].width = 16
AN.cell(4, 1, "Rand").font = f_h; AN.cell(4, 1).fill = fill_h
def sumy(key, y): return pick(lambda w: f"SUMIFS({rng(w, key)},{rng(w, 'year')},{y})")
def endy(key, y): return pick(lambda w: f"INDEX({rng(w, key)},MATCH(DATE({y},{12 if y < 2029 else 10},1),{rng(w, 'date')},0))")
ar = 5
ANNUAL = [("Paying churches at the end", "paying", "end", N), ("Live churches at the end", "live", "end", N), ("Reps at the end", "reps", "end", N),
          (None, None, None, None),
          ("Revenue", "pl_rev", "sum", R), ("Cost to serve", "pl_cos", "sum", R), ("Gross profit", "gp", "sum", R),
          ("Operating costs", "pl_opex", "sum", R), ("EBITDA", "ebitda", "sum", R), ("Depreciation", "dep", "sum", R),
          ("Company tax", "tax", "sum", R), ("Net profit", "np", "sum", R), (None, None, None, None),
          ("VAT paid to SARS", "cf_vat", "sum", R), ("Money raised", "cf_raise", "sum", R), ("Cash at the end", "cash", "end", R)]
for label, key, kind, fmt in ANNUAL:
    if label is None:
        ar += 1; continue
    AN.cell(ar, 1, label).font = f_bold if key in ("pl_rev", "ebitda", "np", "cash") else f_norm
    for i, (_, y) in enumerate(years):
        c = AN.cell(ar, 2 + i, "=" + (sumy(key, y) if kind == "sum" else endy(key, y)))
        c.number_format = fmt; c.font = f_link
    ar += 1
AN.cell(ar + 1, 1, "Revenue is after VAT once Churpay must register. Tax is paid in the month it is earned here (in practice: provisional tax twice a year).").font = f_note

# ------------------------------------------------------------------ Use of funds
UF = wb.create_sheet("Use of funds")
UF["A1"] = "Use of funds: the first 24 months after the money arrives"; UF["A1"].font = f_title
UF["A2"] = "What the raise pays for that the self-funded plan would not: the extra reps and the lines switched on under 'Extra spending' on Assumptions. Selected scenario."
UF["A2"].font = f_note
for i, h in enumerate(["Group", "Rand", "Share"], 1):
    c = UF.cell(4, i, h); c.font = f_h; c.fill = fill_h
UF.column_dimensions["A"].width = 40; UF.column_dimensions["B"].width = 16; UF.column_dimensions["C"].width = 10
win_from = ref["raise_date"]; win_to = f"EDATE({ref['raise_date']},24)"
def sum24(key): return pick(lambda w: f"SUMIFS({rng(w, key)},{rng(w, 'date')},\">=\"&{win_from},{rng(w, 'date')},\"<\"&{win_to})")
groups = {}
for key, label, amt, st, months, kind, on, group in EXTRAS:
    groups.setdefault(group, []).append(key)
ur = 5
funded_reps = f"SUMPRODUCT({REPR('C')},{REPR('H')})*{ref['rep_fixed']}"
UF.cell(ur, 1, "Sales team: extra reps (base pay and fuel)").font = f_norm
UF.cell(ur, 2, f"=IF({ref['raise']}>0,{funded_reps},0)").number_format = R
ur += 1
first_g = ur - 1
for group, keys in groups.items():
    UF.cell(ur, 1, group).font = f_norm
    UF.cell(ur, 2, "=" + "+".join(sum24(k) for k in keys)).number_format = R
    ur += 1
def sum_to24(key): return pick(lambda w: f"SUMIFS({rng(w, key)},{rng(w, 'date')},\"<\"&{win_to})")
UF.cell(ur, 1, "oBasket: prototypes and the first 50 baskets").font = f_norm
UF.cell(ur, 2, "=" + sum_to24("c_ob") + "+" + sum_to24("ob_capex")).number_format = R; ur += 1
UF.cell(ur, 1, "Equipment and fit-out").font = f_norm
UF.cell(ur, 2, "=" + sum24("capex") + "-" + sum24("ob_capex")).number_format = R; ur += 1
UF.cell(ur, 1, "Costs of raising").font = f_norm
UF.cell(ur, 2, f"=IF({ref['raise']}>0,{ref['raise']}*{ref['raise_fee']}+{ref['raise_legal']},0)").number_format = R; ur += 1
UF.cell(ur, 1, "Total planned").font = f_bold
UF.cell(ur, 2, f"=SUM(B{first_g}:B{ur - 1})").number_format = R; tot = ur; ur += 1
UF.cell(ur, 1, "Amount raised (private round and platform)").font = f_bold
UF.cell(ur, 2, f"={ref['raise']}+{ref['private']}").number_format = R; UF.cell(ur, 2).font = f_link; ur += 1
UF.cell(ur, 1, "Left over as a buffer (negative = the churches' income has to cover it)").font = f_norm
UF.cell(ur, 2, f"=B{ur - 1}-B{tot}").number_format = R; ur += 1
for x in range(first_g, tot + 1):
    UF.cell(x, 3, f"=IF($B${tot}=0,0,B{x}/$B${tot})").number_format = P
UF.cell(ur + 1, 1, "Extra reps are costed for the months they work inside the 24; their commission is paid from the churches they win and is left out here.").font = f_note

# ------------------------------------------------------------------ Cap table
CT = wb.create_sheet("Cap table")
CT["A1"] = "Cap table: who owns Churpay before and after the raise"; CT["A1"].font = f_title
CT["A2"] = "From the share raise plan (draft 1). Not an offer: a lawyer confirms the route, the share split and the MOI first."; CT["A2"].font = f_note
CT.column_dimensions["A"].width = 46; CT.column_dimensions["B"].width = 16; CT.column_dimensions["C"].width = 14; CT.column_dimensions["D"].width = 12
for i, h in enumerate(["", "Shares", "Rand", "Owns"], 1):
    c = CT.cell(4, i, h); c.font = f_h; c.fill = fill_h
CT["A5"] = "Founder shares today"; CT["B5"] = 100; CT["B5"].font = f_in
CT["A6"] = "Shares after the split (pre-money ÷ price)"; CT["B6"] = f"=ROUND({ref['premoney']}/{ref['price']},0)"; CT["B6"].number_format = N
CT["A7"] = "Split: each share becomes"; CT["B7"] = "=IF(B5=0,0,B6/B5)"; CT["B7"].number_format = N
CT["A8"] = "Private round shares (s96(1)(g))"; CT["B8"] = f"=ROUND({ref['private']}/{ref['price']},0)"; CT["C8"] = f"={ref['private']}"
CT["A9"] = "Platform round shares"; CT["B9"] = f"=ROUND({ref['raise']}/{ref['price']},0)"; CT["C9"] = f"={ref['raise']}"
CT["A10"] = "Total shares after"; CT["B10"] = "=B6+B8+B9"
CT["A12"] = "Founder"; CT["B12"] = "=B6"; CT["C12"] = f"={ref['premoney']}"; CT["D12"] = "=IF($B$10=0,0,B12/$B$10)"
CT["A13"] = "Private round investors"; CT["B13"] = "=B8"; CT["C13"] = "=C8"; CT["D13"] = "=IF($B$10=0,0,B13/$B$10)"
CT["A14"] = "Platform investors"; CT["B14"] = "=B9"; CT["C14"] = "=C9"; CT["D14"] = "=IF($B$10=0,0,B14/$B$10)"
CT["A15"] = "Total"; CT["B15"] = "=SUM(B12:B14)"; CT["C15"] = "=SUM(C12:C14)"; CT["D15"] = "=SUM(D12:D14)"
CT["A17"] = "Value after the raise (post-money)"; CT["C17"] = "=C15"
CT["A18"] = "One R1,000 share owns"; CT["D18"] = "=IF(B10=0,0,1/B10)"; CT["D18"].number_format = '0.0000%'
CT["A19"] = "Value as a multiple of revenue over the next 12 months"; CT["C19"] = "=IFERROR(" + ref["premoney"] + "/" + pick(lambda w: f"SUMIFS({rng(w, 'rev')},{rng(w, 'date')},\">=\"&{ref['start']},{rng(w, 'date')},\"<\"&EDATE({ref['start']},12))") + ",0)"
CT["C19"].number_format = '0.0"x"'
for r_ in range(5, 20):
    for c_ in (2, 3):
        x = CT.cell(r_, c_)
        if x.value is not None and c_ == 2: x.number_format = N
        if x.value is not None and c_ == 3 and r_ != 19: x.number_format = R
    if CT.cell(r_, 4).value is not None and r_ != 18: CT.cell(r_, 4).number_format = P
for r_ in (15, 17):
    CT.cell(r_, 1).font = f_bold
CT["A21"] = "A pre-money far above a year's revenue needs a reason investors accept (growth already shown, comparable sales). Revisit before any offer."
CT["A21"].font = f_note

# ------------------------------------------------------------------ Actuals
AC = wb.create_sheet("Actuals")
AC["A1"] = "Actuals against the plan"; AC["A1"].font = f_title
AC["A2"] = "Fill one row a month from owner portal › Board and Finance (blue). The plan columns come from the selected scenario. The first row is an example; replace it with the real month."
AC["A2"].font = f_note
hd = ["Month", "Paying churches", "Plan", "Revenue", "Plan", "Costs", "Plan", "Cash at month end", "Plan", "Notes"]
for i, h in enumerate(hd, 1):
    c = AC.cell(4, i, h); c.font = f_h; c.fill = fill_h
for c, wd in zip("ABCDEFGHIJ", (10, 14, 10, 14, 12, 14, 12, 16, 14, 50)):
    AC.column_dimensions[c].width = wd
for i in range(5, 5 + 36):
    m = AC.cell(i, 1, f"=EDATE({ref['start']},{i - 5})" if i > 5 else f"={ref['start']}"); m.number_format = D; m.font = f_norm
    for cc in (2, 4, 6, 8):
        AC.cell(i, cc).font = f_in; AC.cell(i, cc).number_format = R if cc > 2 else N
    for cc, key in ((3, "paying"), (5, "rev"), (7, None), (9, "cash")):
        if key:
            expr = pick(lambda w: f"IFERROR({at(w, key, f'A{i}')},\"\")")
        else:
            expr = pick(lambda w: f"IFERROR({at(w, 'staff', f'A{i}')}+{at(w, 'other', f'A{i}')},\"\")")
        c = AC.cell(i, cc, "=" + expr); c.font = f_link; c.number_format = N if cc == 3 else R
    AC.cell(i, 10).font = f_in
AC["B5"] = 2; AC["D5"] = 1540; AC["F5"] = 600
AC["J5"] = "EXAMPLE from the Board investor update of 10 October 2026 (income R1 540, costs R600). Replace with November 2026."
AC.freeze_panes = "B5"

# ------------------------------------------------------------------ Cover
CV = wb.create_sheet("Cover", 0)
CV.column_dimensions["A"].width = 46; CV.column_dimensions["B"].width = 22; CV.column_dimensions["C"].width = 70
CV["A1"] = "Churpay (Pty) Ltd: financial model"; CV["A1"].font = f_title
CV["A2"] = f"Draft 1 · built {dt.date.today():%d %B %Y} · November 2026 to October 2029 · rand · not audited, not an offer of shares"; CV["A2"].font = f_note
head(CV, 4, "Key numbers (selected scenario)", 3)
keys = [
    ("Scenario: paying churches won per selling rep a month", f"=INDEX(Scenarios!$B$6:$B$9,{ref['scen']})", N),
    ("Private round (bridge)", f"={ref['private']}", R), ("Private round arrives", f"={ref['private_date']}", D),
    ("Platform raise", f"={ref['raise']}", R), ("Platform money arrives", f"={ref['raise_date']}", D),
    ("Value before the raise (pre-money)", f"={ref['premoney']}", R), ("Founder owns after the raise", "='Cap table'!D12", P),
    ("Paying churches, October 2028", f"=INDEX(Scenarios!$C$6:$C$9,{ref['scen']})", N),
    ("Revenue in 2028", f"=INDEX(Scenarios!$E$6:$E$9,{ref['scen']})", R),
    ("Lowest cash", f"=INDEX(Scenarios!$F$6:$F$9,{ref['scen']})", R),
    ("Lowest cash in", f"=INDEX(Scenarios!$G$6:$G$9,{ref['scen']})", D),
    ("Profitable from", f"=INDEX(Scenarios!$H$6:$H$9,{ref['scen']})", D),
    ("Balance sheet balances in every month and scenario", "=IF(SUMPRODUCT(ABS(" + ")+ABS(".join(rng(w, 'bs_check') for w in SCEN) + "))=0,\"Yes\",\"NO: check\")", "@"),
]
for i, (lbl, f, fmt) in enumerate(keys, 5):
    CV.cell(i, 1, lbl).font = f_norm
    c = CV.cell(i, 2, f); c.number_format = fmt; c.font = f_link; c.alignment = Alignment(horizontal="right")
r0 = 5 + len(keys) + 1
head(CV, r0, "How to read and use it", 3)
guide = [
    ("Colours", "Blue = an input · yellow = a key assumption to agree or check · black = a formula · green = a link to another sheet."),
    ("Assumptions", "Every number the plan rests on, with where it came from. Change these, never the formulas."),
    ("Reps", "When each rep starts. 'Base' reps follow Strategic Plan 2027; 'Funded' reps start when the raise arrives."),
    ("Monthly sheets", "One per scenario (2, 4, 7, 10 churches a rep a month): sales, VAT, costs, profit and loss, cash flow and balance sheet."),
    ("Annual", "The selected scenario by year."),
    ("Scenarios", "All four side by side, with the lowest cash and when the business pays its own way."),
    ("Use of funds", "Where the raise goes over its first 24 months."),
    ("Cap table", "Who owns Churpay before and after, and what one R1,000 share owns."),
    ("Actuals", "Fill in each month to show investors the plan against what really happened."),
]
for i, (a_, b_) in enumerate(guide, r0 + 1):
    CV.cell(i, 1, a_).font = f_bold; CV.cell(i, 2, b_).font = f_norm
r1 = r0 + len(guide) + 2
head(CV, r1, "Simplifications and things to check before it goes to an investor", 3)
notes = [
    "PLACEHOLDERS to replace: cash in the bank on 31 October 2026, GoGetta's fees, the cost of getting ready to list, the pre-money value.",
    "VAT threshold of R1 million: confirm the current figure with the accountant. Prices are kept the same after registration by default.",
    "Company tax is charged and paid in the month it is earned (in practice provisional tax, twice a year). Losses carry forward.",
    "No money owed to Churpay by customers: card gifts and subscriptions settle within days.",
    "A region's factor scales the churches its reps win; no rep is promoted out of selling.",
    "Win rate: nothing is measured yet. The first rep started on 1 October 2026; update the base case as Actuals come in.",
    "Churn of 1.5% a month is a choice: no paying church has left in five months.",
]
for i, n in enumerate(notes, r1 + 1):
    c = CV.cell(i, 1, n); c.font = f_note
    CV.merge_cells(start_row=i, start_column=1, end_row=i, end_column=3)

order = ["Cover", "Assumptions", "Reps", "Annual", "Scenarios", "Use of funds", "Cap table", "Actuals"] + [SHEETS[w] for w in SCEN]
wb._sheets = [wb[n] for n in order]
for ws in wb.worksheets:
    ws.sheet_view.showGridLines = False
from openpyxl.workbook.properties import CalcProperties
wb.calculation = CalcProperties(fullCalcOnLoad=True)
wb.save(OUT)
print("saved", OUT)
