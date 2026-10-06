import os, html
from PIL import Image

D = os.path.dirname(os.path.abspath(__file__))
SH = f"{D}/shots"; IM = f"{D}/img"; OUT = f"{D}/web"; os.makedirs(OUT, exist_ok=True)
FONT = "/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/assets/fonts/Figtree-Variable.woff2"

def phone(name):
    src = f"{SH}/{name}.png"; dst = f"{OUT}/{name}.png"
    if not os.path.exists(dst):
        im = Image.open(src).convert("RGBA"); w = 560
        im.resize((w, int(im.height * w / im.width)), Image.LANCZOS).save(dst, optimize=True)
    return os.path.basename(dst)

def portal(name, y0=0, h=1870):
    dst = f"{OUT}/{name}-{y0}.jpg"
    if not os.path.exists(dst):
        im = Image.open(f"{SH}/{name}.png").convert("RGB")
        crop = Image.new("RGB", (2880, h), (241, 242, 243))
        crop.paste(im.crop((0, y0, 2880, min(im.height, y0 + h))), (0, 0))
        crop.resize((2000, int(h * 2000 / 2880)), Image.LANCZOS).save(dst, quality=86)
    return os.path.basename(dst)

def kiosk(name):
    dst = f"{OUT}/{name}.jpg"
    if not os.path.exists(dst):
        im = Image.open(f"{SH}/{name}.png").convert("RGB")
        im.resize((1800, int(im.height * 1800 / im.width)), Image.LANCZOS).save(dst, quality=86)
    return os.path.basename(dst)

LOGO = "logo.png"
Image.open(f"{IM}/m00.png").save(f"{OUT}/{LOGO}")

e = html.escape
CSS = f"""
@font-face{{font-family:Figtree;src:url("file://{FONT}") format("woff2");font-weight:300 800}}
@page{{size:1280px 720px;margin:0}}
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:Figtree,system-ui,sans-serif;color:#141B22;-webkit-print-color-adjust:exact;print-color-adjust:exact}}
.s{{width:1280px;height:720px;position:relative;overflow:hidden;page-break-after:always;background:#fff}}
.s.warm{{background:#FBF0E6}} .s.grey{{background:#F1F2F3}} .s.ink{{background:#141B22;color:#fff}}
.logo{{position:absolute;left:56px;top:40px;height:26px}}
.ink .logo{{filter:brightness(0) invert(1)}}
.foot{{position:absolute;left:56px;right:56px;bottom:26px;display:flex;justify-content:space-between;font-size:11.5px;color:#8A9199}}
.ink .foot{{color:#8A9199}}
.eyebrow{{font-size:13px;font-weight:600;letter-spacing:.08em;text-transform:uppercase;color:#087F73}}
.ink .eyebrow{{color:#5FD3C0}}
h1{{font-size:64px;font-weight:600;letter-spacing:-.03em;line-height:1.02}}
h2{{font-size:38px;font-weight:600;letter-spacing:-.025em;line-height:1.08;margin-top:10px}}
.lede{{font-size:19px;line-height:1.45;color:#4B5560;margin-top:18px;max-width:34ch}}
.ink .lede{{color:#B8BEC5}}
ul.pts{{list-style:none;margin-top:22px;display:grid;gap:12px}}
ul.pts li{{font-size:15.5px;line-height:1.4;padding-left:22px;position:relative;color:#2A333C}}
ul.pts li:before{{content:"";position:absolute;left:0;top:7px;width:9px;height:9px;border-radius:3px;background:#E07A5F;transform:skewX(-8deg)}}
ul.pts li b{{font-weight:600}}
.say{{margin-top:22px;background:#FBF0E6;border-radius:16px;padding:14px 16px;font-size:14px;line-height:1.45;color:#2A333C}}
.grey .say{{background:#fff}}
.say b{{display:block;font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:#A84B34;margin-bottom:4px}}
.tag{{display:inline-block;margin-left:10px;vertical-align:middle;font-size:12px;font-weight:600;letter-spacing:.02em;background:#141B22;color:#fff;border-radius:999px;padding:4px 10px}}
.txt{{position:absolute;left:56px;top:110px;width:400px}}
.txt.wide{{width:430px}}
.phones{{position:absolute;right:48px;top:52px;bottom:56px;display:flex;gap:22px;align-items:center;justify-content:flex-end}}
.phones img{{height:600px;border-radius:40px;filter:drop-shadow(0 18px 30px rgba(20,27,34,.16))}}
.phones.n3{{gap:16px;right:40px}} .phones.n3 img{{height:470px;border-radius:32px}} .txt.n3{{width:340px}} .txt.n3 h2{{font-size:32px}}
.phones figure{{text-align:center}}
.phones figcaption{{font-size:13px;color:#4B5560;margin-top:10px;font-weight:500}}
.shot{{position:absolute;right:40px;top:92px;width:776px;border-radius:14px;box-shadow:0 18px 50px rgba(20,27,34,.16);overflow:hidden;background:#F1F2F3}}
.shot img{{display:block;width:100%}}
.kshot{{position:absolute;right:40px;top:120px;width:748px;border-radius:18px;overflow:hidden;box-shadow:0 18px 50px rgba(20,27,34,.16)}}
.kshot img{{display:block;width:100%}}
.kpair{{position:absolute;right:40px;top:96px;width:760px;display:grid;gap:14px}}
.kpair img{{width:100%;border-radius:14px;box-shadow:0 12px 34px rgba(20,27,34,.14);display:block}}
.cover .txt{{top:200px;width:620px}}
.cover .phones img{{height:620px}}
.grid3{{position:absolute;left:56px;right:56px;top:250px;display:grid;grid-template-columns:repeat(3,1fr);gap:18px}}
.grid4{{position:absolute;left:56px;right:56px;top:240px;display:grid;grid-template-columns:repeat(4,1fr);gap:16px}}
.card{{background:#fff;border-radius:22px;padding:22px}}
.warm .card{{background:#fff}} .ink .card{{background:#1F2830}}
.card h3{{font-size:20px;font-weight:600;letter-spacing:-.01em}}
.card p{{font-size:14px;line-height:1.45;color:#4B5560;margin-top:8px}}
.ink .card p{{color:#B8BEC5}}
.card .k{{font-size:12px;font-weight:600;color:#087F73;letter-spacing:.06em;text-transform:uppercase;margin-bottom:10px}}
.ink .card .k{{color:#5FD3C0}}
.card .big{{font-size:40px;font-weight:600;letter-spacing:-.03em;margin:6px 0 2px}}
.card .big small{{font-size:15px;color:#6B747D;font-weight:400;letter-spacing:0}}
.head{{position:absolute;left:56px;top:110px;right:56px}}
table.t{{position:absolute;left:56px;right:56px;top:220px;border-collapse:collapse;width:1168px;font-size:14.5px}}
table.t th{{text-align:left;font-size:12px;letter-spacing:.06em;text-transform:uppercase;color:#6B747D;font-weight:600;padding:10px 14px;border-bottom:1.5px solid #D9DDE1}}
table.t td{{padding:12px 14px;border-bottom:1px solid #E7EAED;vertical-align:top;line-height:1.35}}
table.t td:first-child{{font-weight:600;width:230px}}
table.t.tight td{{padding:7px 14px}} table.t.tight th{{padding:6px 14px}}
.num{{position:absolute;right:56px;top:40px;font-size:12px;color:#8A9199}}
"""

def page(slides, title):
    return f"<!doctype html><html><head><meta charset=utf-8><title>{e(title)}</title><style>{CSS}</style></head><body>{''.join(slides)}</body></html>"

class Deck:
    def __init__(self, title, short):
        self.title, self.short, self.slides = title, short, []
    def add(self, inner, cls=""):
        self.slides.append((inner, cls))
    def render(self, extra_first=None):
        out = []
        n = len(self.slides)
        for i, (inner, cls) in enumerate(self.slides):
            foot = f'<div class="foot"><span>Churpay · {e(self.short)} · for Churpay sales partners</span><span>Screens show demo data · {i+1} / {n}</span></div>'
            out.append(f'<section class="s {cls}"><img class="logo" src="{LOGO}">{inner}{foot}</section>')
        return out

def pts(items):
    return "<ul class=pts>" + "".join(f"<li>{i}</li>" for i in items) + "</ul>"

def say(t):
    return f'<div class="say"><b>Say this</b>{t}</div>'

def phones_slide(d, eyebrow, title, lede, items, shots, sayt=None, caps=None, cls="", tag=""):
    n = len(shots)
    figs = "".join(f'<figure><img src="{phone(s)}">' + (f"<figcaption>{e(caps[i])}</figcaption>" if caps else "") + "</figure>" for i, s in enumerate(shots))
    t = f' <span class="tag">{tag}</span>' if tag else ""
    body = f'<div class="txt n{n}"><div class="eyebrow">{eyebrow}</div><h2>{title}{t}</h2>' + (f'<p class="lede">{lede}</p>' if lede else "") + pts(items) + (say(sayt) if sayt else "") + "</div>"
    d.add(body + f'<div class="phones n{n}">{figs}</div>', cls)

def portal_slide(d, eyebrow, title, items, img, sayt=None, tag="", y0=0, cls="grey"):
    t = f' <span class="tag">{tag}</span>' if tag else ""
    body = f'<div class="txt" style="width:390px"><div class="eyebrow">{eyebrow}</div><h2 style="font-size:34px">{title}{t}</h2>' + pts(items) + (say(sayt) if sayt else "") + "</div>"
    d.add(body + f'<div class="shot"><img src="{portal(img, y0)}"></div>', cls)

def kiosk_slide(d, eyebrow, title, items, imgs, sayt=None, tag=""):
    t = f' <span class="tag">{tag}</span>' if tag else ""
    body = f'<div class="txt" style="width:400px"><div class="eyebrow">{eyebrow}</div><h2 style="font-size:34px">{title}{t}</h2>' + pts(items) + (say(sayt) if sayt else "") + "</div>"
    if len(imgs) == 1:
        body += f'<div class="kshot"><img src="{kiosk(imgs[0])}"></div>'
    else:
        body += '<div class="kpair" style="width:400px;right:56px;top:70px">' + "".join(f'<img src="{kiosk(i)}">' for i in imgs) + "</div>"
    d.add(body, "grey")

def cover(d, eyebrow, title, lede, shots):
    figs = "".join(f'<figure><img src="{phone(s)}"></figure>' for s in shots)
    d.add(f'<div class="txt"><div class="eyebrow">{eyebrow}</div><h1>{title}</h1><p class="lede">{lede}</p></div><div class="phones">{figs}</div>', "warm cover")

def cover_wide(d, eyebrow, title, lede, img, kind="portal"):
    src = portal(img) if kind == "portal" else kiosk(img)
    d.add(f'<div class="txt" style="top:180px;width:430px"><div class="eyebrow">{eyebrow}</div><h1 style="font-size:58px">{title}</h1><p class="lede">{lede}</p></div>'
          f'<div class="shot" style="top:150px;width:720px"><img src="{src}"></div>', "warm cover")

def closing(d, title, lines):
    cards = "".join(f'<div class="card"><div class="k">{e(k)}</div><h3>{h}</h3><p>{p}</p></div>' for k, h, p in lines)
    d.add(f'<div class="head"><div class="eyebrow">Next step</div><h2 style="font-size:46px">{title}</h2></div><div class="grid3">{cards}</div>', "ink")

CLOSE = [
    ("Show it", "Scan the QR with your own phone", "Give R10 to the demo church while the pastor watches. Then open the portal and show the gift arriving."),
    ("Sign them up", "churpay.com/onboarding?rep=<i>your code</i>", "Your signup link ties the church to you. The church fills in five short steps; Churpay verifies it."),
    ("Not sure?", "“Let me confirm and come back to you today.”", "Never promise what the product does not do. Ask the founder, then call back the same day."),
]

decks = {}

# ---------------- Member app ----------------
d = Deck("Churpay member app", "Member app")
cover(d, "The member app · iPhone, iPad and Android", "Giving in<br>under a minute.",
      "What every member carries: give to any fund, see every gift, and follow church life between Sundays.",
      ["member-00", "member-12"])
phones_slide(d, "Giving", "Four taps from open to given.",
             "Pick the church, pick a fund, choose the amount, confirm.",
             ["<b>Funds the church sets up</b>: Tithe, Offering, Building, Missions, camps and more",
              "<b>Once, weekly or monthly</b> from the same screen",
              "<b>The fee is shown before paying</b>. Churpay's platform fee is added on top and paid by the giver"],
             ["member-07", "member-09", "member-10"], caps=["Choose an amount", "Choose a fund", "Confirm, fee shown"],
             sayt="“Your member sees exactly what they pay before they tap confirm. No surprises.”")
phones_slide(d, "Receipts", "Every gift, on record.", "",
             ["<b>Instant confirmation</b> with a reference for every gift",
              "<b>Full giving history</b>, filtered by fund",
              "<b>Given this year</b> total, the start of the member's Section 18A record"],
             ["member-12", "member-13"], caps=["Gift complete", "Giving history"],
             sayt="“No more ‘did my EFT arrive?’ The member and the church see the same record.”")
phones_slide(d, "Recurring giving", "Tithe on payday, automatically.", "",
             ["<b>Monthly or weekly plans</b> per fund, charged to a saved card",
              "<b>Pause, resume or edit</b> any time, from the phone",
              "The church sees <b>failing and paused plans</b> in the portal and can follow up"],
             ["member-14", "member-19"], caps=["Recurring plans", "Profile"])
phones_slide(d, "No app? No problem.", "A giving page for every church.", "",
             ["<b>Each church gets its own web giving page</b> and QR code for the screen or the bulletin",
              "<b>Visitors give without an account</b> or a download",
              "Members can <b>scan the QR</b> in the app too"],
             ["member-27", "member-15"], caps=["Web giving page", "Scan a Churpay QR"],
             sayt="Scan the demo QR with your own phone and give R10 while the pastor watches.")
phones_slide(d, "Church life", "More than giving.", "",
             ["<b>This Sunday</b>: service times, directions, check-in",
              "<b>Events, groups, prayer, serving rosters</b> and the church calendar",
              "<b>Projects</b>: the building fund with a live progress bar"],
             ["member-16", "member-17"], caps=["Church Life", "Projects"])
phones_slide(d, "Families", "Check the whole family in.", "",
             ["<b>One tap checks in the household</b>, children included",
              "Children get a <b>pickup code</b> for safe collection",
              "<b>Can't make it?</b> Send apologies to the pastor in two taps"],
             ["member-36", "member-37", "member-38"], caps=["Who's here today?", "Checked in", "Send apologies"])
phones_slide(d, "Staying in touch", "The church reaches every member.", "",
             ["<b>Push notifications</b> for services, events and receipts",
              "<b>English, isiZulu and Sesotho</b>, with rand and South African dates",
              "<b>Works on iPhone, iPad and Android</b>, including tablets"],
             ["member-18", "member-35"], caps=["Notifications", "Language"])
closing(d, "Show the member app in every demo.", CLOSE)
decks["Churpay-Member-App"] = d

# ---------------- Admin portal ----------------
d = Deck("Churpay admin portal", "Admin portal")
cover_wide(d, "The admin portal · on the web", "One screen for the whole church.",
           "Where the pastor, treasurer and administrator work. Five tabs: Home, Finance, People, Church Life and Admin.", "p-home")
portal_slide(d, "Home", "The week at a glance.",
             ["<b>This Sunday</b>: services and when kids check-in opens",
              "<b>Awaiting you</b>: refunds, cash counts and payouts that need an admin",
              "<b>Month close</b> progress and <b>giving performance</b> by month"],
             "p-home", sayt="Open Home first in every demo. Then show the gift you just made arriving in Finance.")
portal_slide(d, "Finance", "See this month's giving, right now.",
             ["<b>Total giving, gifts, average gift</b> and first-time givers",
              "Giving <b>by payment method and by fund</b>, against each fund's target",
              "<b>Every transaction</b> with its reference and status; export to CSV"],
             "p-finance", sayt="Ask: “Can you see this month's giving, by fund, right now?” Then show this.")
portal_slide(d, "Finance › Cash giving", "Cash, counted by two people.",
             ["Envelopes are <b>noted at the door</b> on the kiosk",
              "<b>Two counters</b> enter their PINs; the admin <b>approves</b>",
              "Only then does cash land in the <b>cash register</b>, with recorder and witness"],
             "p-finance-cash", sayt="Use this when the church says “our members still give cash”.")
portal_slide(d, "Finance › Recurring", "Monthly card giving the church can see.",
             ["<b>Active plans and monthly value</b> at a glance",
              "<b>Failing and paused plans</b> flagged, with one-tap member reminders",
              "<b>Next run</b> and the amount expected"],
             "p-finance-recurring")
portal_slide(d, "Finance › Funds", "Funds, targets and QR codes.",
             ["<b>Any number of funds</b>: tithe, building, missions, camps",
              "<b>Monthly targets</b> with progress",
              "<b>A QR code per fund</b>, ready to print as a poster"],
             "p-finance-funds")
portal_slide(d, "Finance › Pledges", "Building-fund pledges, tracked.",
             ["<b>Pledge campaigns</b> with pledged vs paid",
              "Members see <b>their pledge in the app</b>, with a Give button",
              "Every pledge and payment in one list"],
             "p-finance-pledges", tag="Every plan")
portal_slide(d, "Finance › Section 18A", "Tax certificates, done for you.",
             ["<b>Section 18A certificates</b> for the tax year, from real giving",
              "Flags givers <b>missing an ID or tax number</b> and asks them in one message",
              "<b>Preview and issue</b> in February"],
             "p-finance-18a", tag="Every plan", sayt="Pledges and 18A are on every plan, even the free Starter plan.")
portal_slide(d, "Finance › Payouts", "Every rand, traced to the bank.",
             ["<b>Paystack settles weekly</b> into the church's own account",
              "<b>Gross, fees and net</b> on every payout",
              "<b>Details</b> opens the gifts inside each payout"],
             "p-payouts", sayt="“Churpay never holds your money. Here is every payment into your FNB account.”")
d.add(f'<div class="head"><div class="eyebrow">Finance · also inside</div><h2 style="font-size:44px">The church&rsquo;s books, not just its giving.</h2></div><div class="grid4">'
      + "".join(f'<div class="card"><h3>{h}</h3><p>{p}</p></div>' for h, p in [
          ("Payouts", "Every Paystack settlement to the church's own bank account, with fees shown."),
          ("Bank statements", "Import a statement and match it to the register, line by line."),
          ("Expenses & budgets", "Record spending by category and track it against the budget."),
          ("Payroll", "Pay runs and payslips in the same books. Growth includes 5 staff, Church+ 15."),
          ("Refunds", "Owner or admin refunds a gift; support can only request one."),
          ("Giving statements", "A statement per member for any period, as PDF."),
          ("Month close", "Record, count, reconcile, payout, 18A: one checklist per month."),
          ("Exports", "Transactions and reports to CSV for the auditor."),
      ]) + "</div>", "grey")
portal_slide(d, "Finance › Assets", "What the church owns and owes.",
             ["<b>Asset register</b>: sound desk, chairs, the bus, with value after depreciation",
              "<b>Needs attention</b>: items flagged for repair",
              "<b>Liabilities</b>: loans, unpaid bills and overdue items with a Settle button"],
             "p-assets")
portal_slide(d, "People", "Nobody falls through the cracks.",
             ["<b>One directory</b> of members, households and visitors, with each person's photo from the app",
              "<b>Visitors to members</b>: who came, who returned, who joined",
              "<b>Follow-ups</b> assigned to a person, with due dates"],
             "p-people")
portal_slide(d, "Church Life", "Sundays and everything between.",
             ["<b>Attendance</b> by service and <b>children's check-in</b> by room",
              "<b>Calendar, services and service plans</b>, read by the pastors app",
              "<b>Volunteer teams</b>, events with tickets, <b>care and prayer</b>"],
             "p-life")
portal_slide(d, "Church Life › Care", "Care that is never forgotten.",
             ["<b>Apologies</b> from the app, acknowledged with a pastoral reply",
              "<b>Help requests</b>: families in need, assigned to someone and followed to Helped",
              "<b>Follow-ups</b> with due dates, overdue flagged"],
             "p-care")
portal_slide(d, "Church Life › Rooms", "Rooms and equipment, booked.",
             ["<b>Halls, boardroom, kids rooms</b> and equipment in one list",
              "<b>Bookings</b> that need approval wait for the admin",
              "Children are <b>placed in kids rooms</b> by age"],
             "p-rooms")
portal_slide(d, "Church Life › Committees", "Boards and committees, with terms.",
             ["<b>Church board, finance and youth committees</b>",
              "<b>Offices</b>: chairperson, secretary, treasurer",
              "<b>Two-year terms</b>, with a reminder when they end"],
             "p-committees")
portal_slide(d, "Forms", "Registrations, with payment built in.",
             ["<b>Templates</b>: camp or trip, visitor card, membership, volunteer sign-up",
              "<b>Take payment</b> on the form: full fee or a deposit",
              "<b>Every response</b> with what is paid and what is still owed"],
             "p-forms-builder")
portal_slide(d, "Admin", "Set up once, share safely.",
             ["<b>Church profile, logo and branding colours</b>, carried into the app",
              "<b>Paystack</b> connected: money settles in the church's own account",
              "<b>Subscription</b> and a setup checklist"],
             "p-admin")
portal_slide(d, "Admin › Roles", "Everyone sees only their part.",
             ["<b>Roles</b>: owner, admin, pastor, finance, staff and more",
              "A clear table of <b>what each role can do</b>",
              "<b>Kiosk devices and counter PINs</b> managed here"],
             "p-admin-roles", sayt="“Your treasurer sees the money. Your youth leader sees the youth. Nobody sees what they shouldn't.”")
portal_slide(d, "Church Life › Service plans", "Plan Sunday, then tell the team.",
             ["<b>List, order, team, publish</b>: the plan goes to everyone serving",
              "<b>Testimonies</b>: one per service, approved straight into the plan",
              "<b>Volunteer ratings</b> by leaders and pastors after each service"],
             "p-plans", sayt="“Your worship leader, ushers and kids team all see the same plan on their phones.”")
portal_slide(d, "Finance › Payroll", "Staff paid in the same books.",
             ["<b>Employees, pay runs and payslips</b>, printed from the portal",
              "<b>EMP201</b> and payroll tax certificates for the year",
              "<b>Growth includes 5 staff, Church+ 15</b>; each extra is R25 a month"],
             "p-payroll", tag="Growth", sayt="The portal asks before adding a staff member over the plan's limit, so the church is never surprised.")
portal_slide(d, "People › Migration", "Moving in from another app.",
             ["<b>Excel or CSV member import</b>: names split, columns matched for you",
              "<b>Coming from Church Center</b>? People, groups, teams and plans move across",
              "<b>Checks before importing</b>: nothing is saved until the admin says go"],
             "p-migration", sayt="“Bring your spreadsheet. Your members are in by the end of week one.”")
d.add(f'<div class="head"><div class="eyebrow">New on the platform</div><h2 style="font-size:44px">Added since launch.</h2></div><div class="grid4">'
      + "".join(f'<div class="card"><h3>{h}</h3><p>{p}</p></div>' for h, p in [
          ("Branches", "One church, several campuses. Money and people tagged per branch. 1 / 2 / 4 included, then R149 each."),
          ("Testimonies", "Members share one per service; the pastor approves it into the service plan."),
          ("First-time decisions", "Recorded after the altar call, then followed up by the care team."),
          ("Volunteer ratings", "Leaders and pastors rate each volunteer after serving."),
          ("Pastor diaries", "Each pastor's week, with a Secretary role to book appointments and reminders."),
          ("One person, one account", "Sign in with any of your phones or emails. Duplicates are found and merged."),
          ("Households", "Families linked by address, so one tap checks the whole family in."),
          ("Your own pictures", "The church picks the illustrations its members see in the app."),
      ]) + "</div>", "warm")
portal_slide(d, "Church Life › Broadcasts", "One message to the right people.",
             ["<b>Audiences</b>: parents, young adults, members who missed three Sundays",
              "<b>Templates</b> for the messages you send every week",
              "<b>Sent history</b> with how many people each one reached"],
             "p-broadcasts")
d.add(f'<div class="head"><div class="eyebrow">Messaging</div><h2 style="font-size:44px">Say it once. Everyone hears it.</h2></div><div class="grid3">'
      + "".join(f'<div class="card"><div class="k">{k}</div><h3>{h}</h3><p>{p}</p></div>' for k, h, p in [
          ("Included", "Push and email", "Service reminders, event notices, receipts and broadcasts to groups or the whole church."),
          ("Automatic", "Day-before reminders", "Services and calendar activities, sent the afternoon before."),
          ("In the plan", "WhatsApp messages", "50 / 300 / 1,000 a month on Starter / Growth / Church+. Top-ups R69 for 100, R299 for 500. SMS is off."),
      ]) + "</div>", "grey")
closing(d, "Show Home, then the one tab that answers their pain.", CLOSE)
decks["Churpay-Admin-Portal"] = d

# ---------------- Kiosk ----------------
d = Deck("Churpay kiosk", "Kiosk")
cover_wide(d, "The kiosk · a tablet at the door", "Sundays at the building.",
           "Check-in, children's check-in, newcomers and counting the offering, on one tablet.", "kiosk-00", kind="kiosk")
kiosk_slide(d, "Door check-in", "Members check in by name.",
            ["<b>Search by name or phone</b>",
             "<b>Check in the whole household</b> at once",
             "<b>Note an envelope</b> at the door for the cash count"],
            ["kiosk-01", "kiosk-02"])
kiosk_slide(d, "Kids church", "Children in, safely.",
            ["<b>Parent, then children, then done</b>",
             "Each child placed in the <b>right room</b>, allergies shown",
             "A <b>pickup code</b> for the parent; name labels print on iPad with a Brother label printer"],
            ["kiosk-03", "kiosk-04"], sayt="Label printing is iPad + Brother printer. Don't promise it on Android tablets.")
kiosk_slide(d, "Pickup", "Only the right adult collects.",
            ["Teacher enters the <b>pickup code</b> from the label or the parent's app",
             "Shows the <b>registered guardian</b> before release",
             "<b>Wrong guardian?</b> The kiosk tells the teacher to call the kids lead"],
            ["kiosk-05"])
kiosk_slide(d, "Newcomers", "Every visitor, captured.",
            ["<b>Name and phone</b> in a few seconds",
             "Marks a <b>first-time decision</b> for the pastor's team",
             "Can <b>send the visitor the app link on WhatsApp</b>, only if they tick consent"],
            ["kiosk-06", "kiosk-07"])
kiosk_slide(d, "Counting the offering", "Two people. Two PINs. One record.",
            ["<b>Recorder and witness</b> each confirm with their PIN",
             "Amounts <b>per fund</b>, envelopes matched to what the door noted",
             "The count goes to the portal for <b>admin approval</b>"],
            ["kiosk-08", "kiosk-09"], sayt="“Nobody counts alone, and the treasurer sees every count before it's banked.”")
closing(d, "Show the kiosk when they ask about Sundays at the building.", CLOSE)
decks["Churpay-Kiosk"] = d

# ---------------- Pastors & admin apps ----------------
d = Deck("Churpay pastors and admin apps", "Pastors & admin apps")
cover(d, "For church leaders · on the phone", "The church<br>in their pocket.",
      "The pastors app and the admin app put this week's ministry and money on the leader's phone.",
      ["pastor-00", "adminapp-00"])
phones_slide(d, "Pastors app", "This week, this Sunday.", "",
             ["<b>Morning brief</b>: this Sunday, people who need care, last Sunday's numbers",
              "<b>Services</b>: this Sunday's plan and what's coming",
              "<b>Past services and insights</b>: attendance, visitors, new converts"],
             ["pastor-00", "pastor-01"], caps=["Home", "Services"])
phones_slide(d, "Pastors app", "Care and comms.", "",
             ["<b>Care list</b>: hospital visits, new converts, members who missed Sundays",
              "<b>Log a visit or call</b> in seconds",
              "<b>Message the church</b> or a group; see read rates"],
             ["pastor-02", "pastor-03"], caps=["Care", "Comms"])
phones_slide(d, "Pastors app", "Money, without the spreadsheet.", "",
             ["<b>Given this month</b> vs last month",
              "<b>Approve Sunday's cash count</b> from the phone",
              "<b>Log an expense</b> on the go"],
             ["pastor-04", "pastor-05"], caps=["Finance", "More"])
phones_slide(d, "Admin app", "The administrator's week.", "",
             ["<b>Home</b>: given so far this week and what's waiting",
              "<b>Money</b>: approve cash counts, see payouts, all transactions",
              "<b>People</b>: new members, visitors and follow-ups"],
             ["adminapp-00", "adminapp-01", "adminapp-02"], caps=["Home", "Money", "People"])
phones_slide(d, "Admin app", "Sunday and setup.", "",
             ["<b>Live Sunday</b>: checked in, kids in and out, desks",
              "<b>Door and kids desks</b>, QR posters, kiosk tablets",
              "<b>Get paid</b>, funds, profile and logo, team and roles"],
             ["adminapp-03", "adminapp-04"], caps=["Sunday", "Setup"])
closing(d, "Hand the pastor the phone. Let them scroll.", CLOSE)
decks["Churpay-Pastors-and-Admin-Apps"] = d

# ---------------- Overview (opens the full tour) ----------------
o = Deck("Churpay product tour", "Product tour")
cover(o, "Product tour · for sales partners", "Giving first.<br>Then the whole church.",
      "Churpay helps a South African church receive tithes and offerings digitally and run its operation, from members to books, in one system.",
      ["member-00", "pastor-00"])
o.add('<div class="head"><div class="eyebrow">Four parts</div><h2 style="font-size:46px">Learn who uses each one.</h2></div><div class="grid4">'
      + "".join(f'<div class="card"><div class="k">{k}</div><h3>{h}</h3><p>{p}</p></div>' for k, h, p in [
          ("Members", "Member app", "Give, recurring giving, receipts, church life, family check-in. iPhone, iPad, Android."),
          ("Visitors", "Giving page + QR", "The church's own web page. No app or account needed."),
          ("Pastor · treasurer · admin", "Admin portal", "Home, Finance, People, Church Life, Admin. Plus the pastors and admin apps."),
          ("Ushers · kids desk", "Kiosk", "A tablet at the door: check-in, kids, newcomers, counting the offering."),
      ]) + "</div>", "warm")
o.add('<div class="head"><div class="eyebrow">Why churches say yes</div><h2 style="font-size:46px">Four reasons.</h2></div><div class="grid4">'
      + "".join(f'<div class="card"><h3>{h}</h3><p>{p}</p></div>' for h, p in [
          ("Churpay never holds the money", "Giving settles into the church's own bank account through its own Paystack subaccount."),
          ("Priced in rand", "Built for South African churches. Starts at R0."),
          ("Built by a pastor", "The founder is a practising pastor and a software developer."),
          ("Local to the bone", "Section 18A, FICA, two-person cash counts, isiZulu and Sesotho."),
      ]) + "</div>", "grey")

pricing = Deck("Pricing", "Product tour")
pricing.add('<div class="head" style="top:100px"><div class="eyebrow">Pricing · rand · Churpay is not VAT-registered, so no VAT is added</div><h2 style="font-size:40px">Start free. Pay when the church grows.</h2></div>'
            '<table class="t tight" style="top:172px;font-size:13.5px"><tr><th></th><th>Starter</th><th>Growth</th><th>Church+</th></tr>'
            + "".join(f"<tr><td>{a}</td><td>{b}</td><td>{c}</td><td>{d_}</td></tr>" for a, b, c, d_ in [
                ("Monthly", "R0", "R499", "R1,499"),
                ("Annual (about 2 months free)", "R0", "R4,999", "R14,999"),
                ("Size", "0 – 99 people", "100 – 499 people", "500+ people"),
                ("Platform fee per gift, paid by the giver", "R2.50 + 1.5%", "R2.50 + 1.25%", "R2.50 + 1%"),
                ("Admin seats", "1", "5", "Unlimited"),
                ("Branches", "1", "2", "4, then R149 each"),
                ("Payroll staff", "–", "5, then R25 each", "15, then R25 each"),
                ("WhatsApp messages a month", "50", "300", "1,000"),
                ("CHUR AI answers a month", "50", "300", "1,000"),
                ("Adds", "Giving, funds, QR giving, receipts, directory, pledges, Section 18A certificates, projects",
                 "Recurring giving, cash counts, statement import, budgets, payroll, month-end summary, volunteers, care, broadcasts",
                 "Lowest fee per gift, audit history, governance, advanced exports, priority support"),
            ]) + '</table><p style="position:absolute;left:56px;right:56px;bottom:52px;font-size:13px;color:#4B5560;line-height:1.45">Paystack, the payment company, also charges the church a processing fee on card gifts (2.9% + R1, plus VAT). Always explain both fees. Never hide the second one.</p>', "grey")
pricing.add('<div class="head"><div class="eyebrow">Say it right</div><h2 style="font-size:46px">Never promise what it doesn\'t do.</h2></div><div class="grid4">'
            + "".join(f'<div class="card"><div class="k">{k}</div><h3>{h}</h3><p>{p}</p></div>' for k, h, p in [
                ("Payments", "Card and EFT", "Card through Paystack; recurring giving is a card charged monthly. PayShap is not live yet: don't offer it."),
                ("Messages", "WhatsApp and the app", "SMS is switched off. Never promise SMS."),
                ("Plans", "Pledges and 18A on every plan", "Even Starter. Church+ is sold on the lowest fee per gift and governance."),
                ("Kiosk", "Labels print on iPad", "With a Brother label printer. Check-in works on any tablet."),
            ]).replace('class="card"','class="card" style="min-height:200px"') + "</div>", "ink")

def write(name, slides, title):
    p = f"{OUT}/{name}.html"
    open(p, "w").write(page(slides, title)); print(p)

for name, dk in decks.items():
    write(name, dk.render(), dk.title)

# Full tour: overview + every deck (without their covers' duplication kept simple) + pricing
full = Deck("Churpay product tour", "Product tour")
full.slides = o.slides + decks["Churpay-Member-App"].slides[:-1] + decks["Churpay-Admin-Portal"].slides[:-1] \
    + decks["Churpay-Kiosk"].slides[:-1] + decks["Churpay-Pastors-and-Admin-Apps"].slides[:-1] + pricing.slides + [decks["Churpay-Kiosk"].slides[-1]]
full.slides[-1] = (full.slides[-1][0].replace("Show the kiosk when they ask about Sundays at the building.", "Show three things, not thirty."), "ink")
write("Churpay-Product-Tour", full.render(), full.title)
