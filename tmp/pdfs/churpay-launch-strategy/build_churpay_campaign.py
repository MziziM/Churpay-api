from pathlib import Path
from reportlab.pdfgen import canvas
from reportlab.lib.colors import HexColor, white
from reportlab.lib.pagesizes import landscape
from reportlab.lib.utils import ImageReader
from reportlab.platypus import Paragraph, Table, TableStyle
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.enums import TA_LEFT, TA_CENTER


ROOT = Path("/Users/mzizimzwakhe/Documents/Churpay-demo")
OUT = ROOT / "output/pdf/Churpay_Launch_Campaign_Strategy_2026.pdf"
OUT.parent.mkdir(parents=True, exist_ok=True)

W, H = landscape((405, 720))
NAVY = HexColor("#0B2033")
NAVY_2 = HexColor("#102C43")
TEAL = HexColor("#10AA9D")
TEAL_DARK = HexColor("#077D75")
MINT = HexColor("#E8F8F5")
CREAM = HexColor("#F7F3EB")
SAND = HexColor("#D8BA8C")
INK = HexColor("#13243A")
SLATE = HexColor("#536276")
LINE = HexColor("#DCE5E9")
PALE = HexColor("#F4F7F8")
CORAL = HexColor("#EF7D62")
GREEN = HexColor("#2C9B70")

LOGO = ROOT / "churpay-web/public/assets/brand/churpay-logo.png"
MARK = ROOT / "churpay-web/public/assets/brand/churpay-mark.png"
HERO = ROOT / "churpay-web/public/assets/marketing/churpay-hero-member.jpg"
STEWARDSHIP = ROOT / "churpay-web/public/assets/marketing/churpay-vision-stewardship.png"
PHONE = ROOT / "churpay-web/public/assets/marketing/churpay-app-05-confirm.png"


def pstyle(size=14, color=INK, leading=None, bold=False, align=TA_LEFT):
    return ParagraphStyle(
        name=f"s{size}{bold}{align}",
        fontName="Helvetica-Bold" if bold else "Helvetica",
        fontSize=size,
        leading=leading or size * 1.22,
        textColor=color,
        alignment=align,
        spaceAfter=0,
    )


def para(c, text, x, y_top, width, height, size=14, color=INK, bold=False,
         align=TA_LEFT, leading=None):
    p = Paragraph(text, pstyle(size, color, leading, bold, align))
    _, ph = p.wrap(width, height)
    p.drawOn(c, x, y_top - ph)
    return ph


def img_crop(c, path, x, y, w, h, anchor_x=0.5, anchor_y=0.5):
    im = ImageReader(str(path))
    iw, ih = im.getSize()
    scale = max(w / iw, h / ih)
    dw, dh = iw * scale, ih * scale
    dx = x - (dw - w) * anchor_x
    dy = y - (dh - h) * anchor_y
    c.saveState()
    clip = c.beginPath()
    clip.rect(x, y, w, h)
    c.clipPath(clip, stroke=0, fill=0)
    c.drawImage(im, dx, dy, dw, dh, preserveAspectRatio=True, mask="auto")
    c.restoreState()


def rr(c, x, y, w, h, fill, radius=12, stroke=None, sw=1):
    c.setFillColor(fill)
    c.setStrokeColor(stroke or fill)
    c.setLineWidth(sw)
    c.roundRect(x, y, w, h, radius, fill=1, stroke=1 if stroke else 0)


def pill(c, text, x, y, w, fill=TEAL, color=white):
    rr(c, x, y, w, 24, fill, 12)
    para(c, text, x + 8, y + 17, w - 16, 16, 9.5, color, True, TA_CENTER)


def footer(c, page, section="CHURPAY LAUNCH 2026", dark=False):
    color = HexColor("#C9D8DD") if dark else SLATE
    c.setFillColor(color)
    c.setFont("Helvetica-Bold", 7.5)
    c.drawString(38, 18, section)
    c.setFont("Helvetica", 7.5)
    c.drawRightString(W - 38, 18, f"{page:02d}")


def logo(c, x, y, w=115, light_bg=True):
    # Source lockup is transparent and works best on light backgrounds.
    if light_bg:
        c.drawImage(str(LOGO), x, y, width=w, height=w * 352 / 1694,
                    preserveAspectRatio=True, mask="auto")
    else:
        c.drawImage(str(MARK), x, y, width=28, height=28,
                    preserveAspectRatio=True, mask="auto")
        c.setFillColor(white)
        c.setFont("Helvetica-Bold", 17)
        c.drawString(x + 35, y + 6, "churpay")


def base(c, page, title, kicker=None, dark=False, section="CHURPAY LAUNCH 2026", title_top=None):
    c.setFillColor(NAVY if dark else white)
    c.rect(0, 0, W, H, fill=1, stroke=0)
    if kicker:
        c.setFillColor(TEAL if not dark else SAND)
        c.setFont("Helvetica-Bold", 9)
        c.drawString(42, H - 37, kicker.upper())
    para(c, title, 42, title_top or (H - 55), 625, 62, 27, white if dark else NAVY, True,
         leading=29)
    footer(c, page, section, dark)


def bullets(c, items, x, y_top, width, size=13, color=INK, gap=9, bullet_color=TEAL):
    y = y_top
    for item in items:
        c.setFillColor(bullet_color)
        c.circle(x + 4, y - 7, 3, fill=1, stroke=0)
        h = para(c, item, x + 16, y, width - 16, 80, size, color, False,
                 leading=size * 1.25)
        y -= h + gap
    return y


def metric(c, value, label, x, y, w, accent=TEAL):
    rr(c, x, y, w, 80, PALE, 10)
    c.setFillColor(accent)
    c.rect(x, y, 5, 80, fill=1, stroke=0)
    para(c, value, x + 18, y + 62, w - 28, 28, 24, NAVY, True)
    para(c, label, x + 18, y + 31, w - 28, 26, 9.5, SLATE, False, leading=11)


def card(c, title, body, x, y, w, h, fill=PALE, accent=TEAL, num=None):
    rr(c, x, y, w, h, fill, 12)
    c.setFillColor(accent)
    c.rect(x, y + h - 5, w, 5, fill=1, stroke=0)
    if num:
        pill(c, str(num), x + 14, y + h - 39, 34, accent)
        tx = x + 56
    else:
        tx = x + 16
    para(c, title, tx, y + h - 19, w - (tx - x) - 14, 34, 12, NAVY, True)
    para(c, body, x + 16, y + h - 52, w - 32, h - 58, 9.5, SLATE, leading=12)


c = canvas.Canvas(str(OUT), pagesize=(W, H))
c.setTitle("Churpay Launch Campaign Strategy 2026")
c.setAuthor("Churpay")
c.setSubject("Founding Churches launch campaign and controlled market rollout")

# 1 Cover
c.setFillColor(NAVY)
c.rect(0, 0, W, H, fill=1, stroke=0)
img_crop(c, HERO, 385, 0, 335, H, anchor_x=0.7)
c.setFillColor(NAVY)
c.setFillAlpha(0.20)
c.rect(385, 0, 335, H, fill=1, stroke=0)
c.setFillAlpha(1)
pill(c, "STRATEGY / AUGUST 2026", 48, 337, 154, SAND, NAVY)
para(c, "Coming Soon &<br/>Launch Campaign", 48, 292, 320, 130, 34, white, True, leading=36)
para(c, "One Church. One Financial Future.", 48, 149, 300, 42, 15, HexColor("#D7ECE9"), True)
para(c, "Founding Churches rollout | South Africa", 48, 111, 300, 28, 10.5, white)
logo(c, 48, 38, light_bg=False)
c.showPage()

# 2 Executive decision
base(c, 2, "The launch decision", "Executive summary")
para(c, "Launch Churpay as a controlled <b>Founding Churches programme</b> first - then earn the right to go broad.",
     42, 317, 420, 78, 21, NAVY, False, leading=25)
card(c, "CONTROLLED LAUNCH", "14 September 2026<br/>Three supported churches complete a live Sunday cycle.", 42, 92, 190, 112, MINT, TEAL)
card(c, "STABILISE", "15-21 September<br/>Seven consecutive clean days across payments, operations and support.", 248, 92, 190, 112, PALE, SAND)
card(c, "PUBLIC DECISION", "19 October 2026<br/>Proceed only with measured proof, references and operational capacity.", 454, 92, 224, 112, PALE, NAVY_2)
logo(c, 567, 346, 110)
c.showPage()

# 3 objectives
base(c, 3, "What this campaign must accomplish", "Campaign objectives")
objs = [
    ("01", "Create qualified demand", "Reach pastors, executive leaders and finance teams who can make an adoption decision."),
    ("02", "Convert trust into action", "Move interest into a booked briefing, a completed application and a guided activation."),
    ("03", "Prove the weekly loop", "Demonstrate giving, settlement, reconciliation, attendance and follow-up in real churches."),
    ("04", "Build referenceability", "Create approved evidence: outcomes, implementation time, administrator experience and testimony."),
]
for i, (n, t, b) in enumerate(objs):
    x = 42 + (i % 2) * 326
    y = 205 - (i // 2) * 118
    card(c, t, b, x, y, 306, 96, MINT if i in (0, 3) else PALE, TEAL if i != 2 else SAND, n)
c.showPage()

# 4 architecture
base(c, 4, "A three-phase campaign", "Campaign architecture")
phases = [
    ("PHASE 1", "24 Aug - 6 Sep", "AWARENESS & ANTICIPATION", "Vision story\nTeaser series\nLanding page + application\nFounder message", TEAL),
    ("PHASE 2", "7 - 20 Sep", "COMMUNITY & ACTIVATION", "Pastor previews\nFounding Church briefings\nAmbassador content\nControlled launch", SAND),
    ("PHASE 3", "21 Sep - 19 Oct", "PROOF & PUBLIC MOMENTUM", "Church stories\n7-day proof countdown\nPR + livestreams\nPublic launch decision", NAVY_2),
]
for i, (ph, dates, name, body, accent) in enumerate(phases):
    x = 42 + i * 220
    rr(c, x, 73, 200, 225, PALE if i != 1 else CREAM, 14)
    pill(c, ph, x + 16, 256, 72, accent)
    para(c, dates, x + 16, 236, 168, 18, 9, SLATE, True)
    para(c, name, x + 16, 204, 168, 46, 12, NAVY, True, leading=14)
    yy = 151
    for line in body.split("\n"):
        c.setFillColor(accent)
        c.circle(x + 20, yy + 4, 2.5, fill=1, stroke=0)
        para(c, line, x + 30, yy + 11, 150, 18, 9.5, SLATE)
        yy -= 27
c.showPage()

# 5 audience
base(c, 5, "Who we are launching for", "Priority audiences")
aud = [
    ("PASTOR / EXECUTIVE", "Wants trust, ministry impact and less administrative friction.", "Message: lead with confidence; see the whole church clearly."),
    ("FINANCE / TREASURER", "Wants accurate records, reconciliation, controls and compliant reporting.", "Message: every gift traceable; every close-out easier."),
    ("CHURCH ADMIN", "Wants one practical operating system for members, services and communication.", "Message: fewer disconnected tools; one weekly workflow."),
    ("MEMBER / GIVER", "Wants a simple, secure and transparent way to participate.", "Message: give in seconds; stay connected to your church."),
]
for i, (t, b, m) in enumerate(aud):
    x = 42 + (i % 2) * 326
    y = 203 - (i // 2) * 119
    rr(c, x, y, 306, 99, white, 12, LINE)
    pill(c, t, x + 14, y + 61, 132 if i != 1 else 144, TEAL if i < 2 else NAVY_2)
    para(c, b, x + 14, y + 55, 278, 34, 9.5, SLATE, leading=11.5)
    para(c, m, x + 14, y + 25, 278, 24, 9, NAVY, True, leading=11)
c.showPage()

# 6 positioning
base(c, 6, "The Churpay message house", "Positioning")
rr(c, 42, 239, 636, 70, NAVY, 14)
para(c, "ONE CHURCH. ONE FINANCIAL FUTURE.", 62, 286, 596, 34, 22, white, True, TA_CENTER)
para(c, "The trusted financial and operating platform built for African churches.", 62, 258, 596, 22, 11, HexColor("#D7ECE9"), False, TA_CENTER)
pillars = [
    ("TRUST", "Secure payment controls, truthful proof, reliable operations."),
    ("CLARITY", "Giving, members and ministry activity in one connected view."),
    ("STEWARDSHIP", "Faster reconciliation, compliant records and accountable decisions."),
]
for i, (t, b) in enumerate(pillars):
    card(c, t, b, 42 + i * 216, 91, 200, 112, MINT if i == 1 else PALE, TEAL if i != 2 else SAND)
c.showPage()

# 7 funnel
base(c, 7, "Launch funnel", "RACE adapted for Churpay")
stages = [
    ("REACH", "150", "qualified church leads", TEAL),
    ("ACT", "40", "booked product briefings", TEAL_DARK),
    ("CONVERT", "15", "Founding Church applications", NAVY_2),
    ("ACTIVATE", "10", "lighthouse churches", SAND),
    ("RETAIN", "70%+", "day-30 active churches", GREEN),
]
for i, (name, val, label, color) in enumerate(stages):
    x = 42 + i * 127
    rr(c, x, 118, 111, 154, PALE, 12)
    c.setFillColor(color)
    c.rect(x, 252, 111, 20, fill=1, stroke=0)
    para(c, name, x + 8, 266, 95, 14, 8.5, white, True, TA_CENTER)
    para(c, val, x + 8, 223, 95, 42, 25, NAVY, True, TA_CENTER)
    para(c, label, x + 11, 169, 89, 45, 9, SLATE, False, TA_CENTER, leading=11)
    if i < 4:
        c.setFillColor(LINE)
        c.line(x + 111, 194, x + 127, 194)
para(c, "Planning targets, not public claims. Update weekly from CRM and product data.", 42, 86, 636, 24, 9.5, SLATE)
c.showPage()

# 8 phase 1
base(c, 8, "Phase 1: awareness & anticipation", "24 August - 6 September 2026")
bullets(c, [
    "Launch the <b>One Church. One Financial Future.</b> narrative.",
    "Publish a founder-led vision film and six short teaser cuts.",
    "Open a Founding Churches landing page with a qualification form.",
    "Release problem-led stories: disconnected giving, slow reconciliation, fragmented member records.",
    "Begin direct outreach to pastors, finance leaders and church networks.",
], 46, 286, 390, 12.5)
img_crop(c, STEWARDSHIP, 480, 70, 198, 236, anchor_y=0.38)
rr(c, 492, 82, 174, 43, white, 10)
para(c, "The campaign starts with stewardship - not software features.", 503, 112, 152, 30, 9.5, NAVY, True, TA_CENTER, leading=11)
c.showPage()

# 9 content hooks
base(c, 9, "Make the problem visible", "Phase 1 creative direction")
hooks = [
    ("THE GAP", "Your church should not need five disconnected tools to understand one Sunday."),
    ("THE TRUST", "Every gift should be traceable. Every finance team should be able to close with confidence."),
    ("THE INVITATION", "We are inviting ten South African churches to build the future with us."),
    ("THE VISION", "What if the church had a financial operating layer designed around ministry - not retail?"),
]
for i, (t, b) in enumerate(hooks):
    x = 42 + (i % 2) * 326
    y = 202 - (i // 2) * 118
    card(c, t, b, x, y, 306, 96, MINT if i in (0, 3) else PALE, TEAL if i != 2 else SAND)
c.showPage()

# 10 phase 2
base(c, 10, "Phase 2: community & activation", "7 - 20 September 2026")
items = [
    ("Pastor preview", "Two focused online briefings: vision, proof, Q&A and application."),
    ("Finance demo", "Live giving-to-ledger demonstration for treasurers and administrators."),
    ("Leader voices", "Trusted leaders share why the church needs better financial infrastructure."),
    ("Live launch", "Three churches receive guided setup and live-Sunday support."),
]
for i, (t, b) in enumerate(items):
    card(c, t, b, 42 + i * 160, 112, 145, 163, MINT if i == 3 else PALE, TEAL if i < 3 else SAND, str(i + 1))
c.showPage()

# 11 preview format
base(c, 11, "The 45-minute church leader preview", "Conversion event")
agenda = [
    ("00-05", "Welcome + the stewardship problem"),
    ("05-12", "Why Churpay exists"),
    ("12-25", "Live product journey"),
    ("25-32", "Payments, reconciliation and compliance"),
    ("32-38", "Founding Churches offer"),
    ("38-45", "Questions + application"),
]
for i, (tm, item) in enumerate(agenda):
    col = i % 2
    row = i // 2
    x = 42 + col * 326
    y = 250 - row * 66
    pill(c, tm, x, y, 62, TEAL if col == 0 else NAVY_2)
    para(c, item, x + 76, y + 19, 230, 26, 11, NAVY, True)
para(c, "Every session ends with one action: apply for the Founding Churches cohort.", 42, 63, 636, 24, 11, TEAL_DARK, True)
c.showPage()

# 12 phase 3
base(c, 12, "Phase 3: proof & public momentum", "21 September - 19 October 2026", title_top=H - 75)
bullets(c, [
    "Turn real church outcomes into short proof stories - with written approval.",
    "Publish a seven-day countdown built around evidence, not hype.",
    "Host pastor and finance-leader livestream conversations.",
    "Pitch faith, business and technology media with a South African church-finance story.",
    "Hold the public launch decision only after product and operating gates pass.",
], 46, 286, 386, 12.5)
rr(c, 470, 92, 208, 200, NAVY, 16)
para(c, "PROOF BEFORE PROMOTION", 490, 258, 168, 45, 17, white, True, TA_CENTER, leading=19)
para(c, "No inflated counters.<br/>No unnamed outcomes.<br/>No readiness claims ahead of evidence.", 498, 195, 152, 70, 10, HexColor("#D7ECE9"), False, TA_CENTER, leading=14)
pill(c, "TRUST IS THE CAMPAIGN", 500, 116, 148, SAND, NAVY)
c.showPage()

# 13 countdown
base(c, 13, "Seven days to the public decision", "Countdown series")
days = [
    ("D-7", "WHY", "The church-finance gap"),
    ("D-6", "GIVE", "A faster member journey"),
    ("D-5", "TRACE", "Every gift accounted for"),
    ("D-4", "CLOSE", "A better Sunday close-out"),
    ("D-3", "LEAD", "One operational view"),
    ("D-2", "PROVE", "A lighthouse story"),
    ("D-1", "INVITE", "The public moment"),
]
for i, (d, t, b) in enumerate(days):
    x = 36 + i * 96
    rr(c, x, 105, 84, 170, MINT if i in (0, 6) else PALE, 10)
    pill(c, d, x + 12, 239, 60, TEAL if i < 6 else SAND, white if i < 6 else NAVY)
    para(c, t, x + 7, 205, 70, 24, 10, NAVY, True, TA_CENTER)
    para(c, b, x + 8, 168, 68, 48, 8.5, SLATE, False, TA_CENTER, leading=10.5)
c.showPage()

# 14 channels
base(c, 14, "Channel strategy", "Where the campaign comes to life")
channels = [
    ("DIRECT", "Founder outreach, church networks, referrals, WhatsApp and email.", "Primary conversion"),
    ("SOCIAL", "Facebook, Instagram, LinkedIn, TikTok and short-form video.", "Story + retargeting"),
    ("LIVE", "Pastor previews, finance demos, livestreams and launch Sunday.", "Trust building"),
    ("EARNED", "Christian radio, podcasts, business press and partner newsletters.", "Credibility"),
]
for i, (t, b, role) in enumerate(channels):
    x = 42 + (i % 2) * 326
    y = 202 - (i // 2) * 118
    rr(c, x, y, 306, 96, PALE, 12)
    pill(c, t, x + 14, y + 59, 75, TEAL if i < 2 else NAVY_2)
    para(c, role, x + 101, y + 76, 186, 18, 9, TEAL_DARK, True)
    para(c, b, x + 14, y + 48, 276, 39, 9.5, SLATE, leading=12)
c.showPage()

# 15 content engine
base(c, 15, "One story becomes an entire content engine", "Content system")
rr(c, 42, 222, 180, 75, NAVY, 14)
para(c, "1 CORE STORY", 58, 272, 148, 24, 18, white, True, TA_CENTER)
para(c, "Founder / church / product", 58, 244, 148, 20, 9, HexColor("#D7ECE9"), False, TA_CENTER)
outs = [
    ("6", "short videos"), ("3", "carousel posts"), ("2", "email stories"),
    ("1", "leader briefing"), ("1", "press angle"), ("1", "case-study draft")
]
for i, (n, label) in enumerate(outs):
    x = 276 + (i % 3) * 132
    y = 221 - (i // 3) * 102
    metric(c, n, label, x, y, 116, TEAL if i < 3 else SAND)
c.setStrokeColor(TEAL)
c.setLineWidth(2)
c.line(222, 260, 260, 260)
c.line(260, 260, 260, 171)
c.line(260, 260, 276, 260)
c.line(260, 171, 276, 171)
c.showPage()

# 16 deliverables
base(c, 16, "Campaign deliverables", "Production scope")
data = [
    ["WORKSTREAM", "DELIVERABLE", "TIMING"],
    ["Strategy", "Message house, funnel, content calendar, reporting dashboard", "Week 1"],
    ["Launch hub", "Founding Churches landing page, application and email flow", "Week 1-2"],
    ["Creative", "Hero film, 12 short videos, 18 social assets, launch toolkit", "Weeks 1-6"],
    ["Community", "2 pastor previews, 2 finance demos, ambassador briefing", "Weeks 2-4"],
    ["Activation", "3 controlled church launches with live support", "14 Sep"],
    ["Proof + PR", "3 proof stories, press pack, livestreams, public moment", "Weeks 5-8"],
    ["Reporting", "Weekly funnel, channel, product and operational scorecard", "Weekly"],
]
tbl = Table(data, colWidths=[105, 405, 110], rowHeights=[27] + [33] * 7)
tbl.setStyle(TableStyle([
    ("BACKGROUND", (0, 0), (-1, 0), NAVY), ("TEXTCOLOR", (0, 0), (-1, 0), white),
    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
    ("FONTNAME", (0, 1), (0, -1), "Helvetica-Bold"),
    ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
    ("FONTSIZE", (0, 0), (-1, -1), 8.5), ("LEADING", (0, 0), (-1, -1), 10.5),
    ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
    ("BACKGROUND", (0, 1), (-1, -1), PALE),
    ("ROWBACKGROUNDS", (0, 1), (-1, -1), [white, PALE]),
    ("GRID", (0, 0), (-1, -1), 0.5, LINE),
    ("LEFTPADDING", (0, 0), (-1, -1), 8), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
]))
tbl.wrapOn(c, 620, 270)
tbl.drawOn(c, 50, 58)
c.showPage()

# 17 offer
base(c, 17, "The Founding Churches offer", "Conversion proposition")
rr(c, 42, 219, 636, 83, MINT, 14)
para(c, "TEN CHURCHES. GUIDED ACTIVATION. DIRECT ACCESS TO THE BUILDERS.", 62, 277, 596, 38, 14, NAVY, True, TA_CENTER, leading=16)
para(c, "A cohort for churches ready to prove a stronger weekly financial and operating rhythm.", 62, 238, 596, 22, 10, TEAL_DARK, False, TA_CENTER)
benefits = [
    "Guided setup and member import", "Fund and giving-link configuration",
    "Admin and finance-team training", "Test gift and first-settlement verification",
    "Launch-Sunday support", "Day-7 and day-30 operating reviews",
]
for i, b in enumerate(benefits):
    x = 50 + (i % 3) * 214
    y = 172 - (i // 3) * 62
    c.setFillColor(TEAL)
    c.circle(x + 9, y + 8, 8, fill=1, stroke=0)
    c.setFillColor(white)
    c.setFont("Helvetica-Bold", 9)
    c.drawCentredString(x + 9, y + 5, "OK")
    para(c, b, x + 26, y + 18, 176, 34, 9.5, NAVY, True, leading=11)
c.showPage()

# 18 readiness
base(c, 18, "Marketing cannot outrun readiness", "Launch operating gate")
gates = [
    ("PAYMENTS", "Strict release gate passes; real low-value gift settles and reconciles."),
    ("MONEY PATH", "Project attribution, anonymous email policy and cash treatment verified."),
    ("MOBILE", "Admin/member journeys pass on physical iPhone and Android; push verified."),
    ("RECOVERY", "Backup, rollback and incident escalation rehearsed."),
    ("SUPPORT", "Published hours, Sunday duty roster and response ownership in place."),
    ("LEGAL", "Terms, privacy, PAIA and payment disclosures reviewed and linked."),
]
for i, (t, b) in enumerate(gates):
    x = 42 + (i % 3) * 216
    y = 206 - (i // 3) * 120
    card(c, t, b, x, y, 200, 100, PALE, TEAL if i < 3 else SAND, str(i + 1))
c.showPage()

# 19 launch Sunday
base(c, 19, "Controlled launch Sunday", "14 September 2026")
steps = [
    ("06:30", "Systems check", "Health, payment providers, workers, dashboards."),
    ("08:00", "Church check-in", "Admin access, giving links, QR and support contacts."),
    ("SERVICE", "Live monitoring", "Payments, webhook inbox, errors and support queue."),
    ("+30 MIN", "First close-out", "Verify gifts, exceptions and church-facing totals."),
    ("MONDAY", "Reconciliation", "Settlement status, exceptions, learning review."),
]
for i, (tm, t, b) in enumerate(steps):
    x = 42 + i * 127
    rr(c, x, 111, 111, 171, MINT if i in (0, 4) else PALE, 12)
    pill(c, tm, x + 12, 244, 87, TEAL if i < 4 else SAND, white if i < 4 else NAVY)
    para(c, t, x + 10, 218, 91, 30, 10.5, NAVY, True, TA_CENTER)
    para(c, b, x + 10, 177, 91, 54, 8.5, SLATE, False, TA_CENTER, leading=10.5)
c.showPage()

# 20 timeline
base(c, 20, "Eight-week launch roadmap", "24 August - 19 October 2026")
weeks = [
    ("W1", "24 Aug", "Scope lock\nMessage house\nLanding page"),
    ("W2", "31 Aug", "Creative drop\nOutreach\nInternal rehearsal"),
    ("W3", "7 Sep", "Pastor previews\nChurch setup\nTraining"),
    ("W4", "14 Sep", "CONTROLLED\nLAUNCH\n3 churches"),
    ("W5", "21 Sep", "Stabilise\nProof capture\nPR prep"),
    ("W6", "28 Sep", "Expand cohort\nLeader content\nRetargeting"),
    ("W7", "5 Oct", "Case stories\nLivestreams\nMedia outreach"),
    ("W8", "12 Oct", "Countdown\nGo/no-go\nPublic decision"),
]
for i, (w, d, body) in enumerate(weeks):
    x = 28 + i * 86
    special = i in (3, 7)
    rr(c, x, 102, 76, 177, NAVY if special else PALE, 10)
    pill(c, w, x + 10, 245, 56, SAND if special else TEAL, NAVY if special else white)
    para(c, d, x + 7, 222, 62, 18, 8.5, white if special else SLATE, True, TA_CENTER)
    para(c, body.replace("\n", "<br/>"), x + 7, 190, 62, 80, 8.5,
         white if special else NAVY, special, TA_CENTER, leading=12)
c.showPage()

# 21 scorecard
base(c, 21, "The launch scorecard", "Measured weekly", title_top=H - 75)
metrics = [
    ("150", "qualified church leads"), ("40", "booked briefings"),
    ("15", "completed applications"), ("10", "lighthouse churches"),
    ("<=48h", "approval to first gift"), ("7 days", "clean stability gate"),
    ("0", "critical payment incidents"), ("3", "approved proof stories"),
]
for i, (v, l) in enumerate(metrics):
    x = 42 + (i % 4) * 160
    y = 201 - (i // 4) * 105
    metric(c, v, l, x, y, 145, TEAL if i < 4 else SAND)
para(c, "Primary north star: percentage of onboarded churches completing giving, attendance, reconciliation and follow-up every week.", 42, 82, 636, 28, 9.5, NAVY, True)
c.showPage()

# 22 budget
base(c, 22, "Working campaign budgets", "Planning scenarios - excludes VAT")
plans = [
    ("LEAN", "R95k", "Founder-led creative\nOrganic + direct outreach\nTwo briefings\nR20k media"),
    ("GROWTH / RECOMMENDED", "R245k", "Hero film + content system\nFocused paid media\nCommunity activations\nPR + launch production"),
    ("FLAGSHIP", "R495k", "Broader production\nInfluencer stipends\nMulti-platform media\n100-person launch event"),
]
for i, (name, value, body) in enumerate(plans):
    x = 42 + i * 216
    chosen = i == 1
    rr(c, x, 93, 200, 207, NAVY if chosen else PALE, 14)
    pill(c, name, x + 16, 259, 168, SAND if chosen else TEAL, NAVY if chosen else white)
    para(c, value, x + 16, 226, 168, 36, 24, white if chosen else NAVY, True, TA_CENTER)
    para(c, body.replace("\n", "<br/>"), x + 22, 174, 156, 84, 9.5,
         HexColor("#D7ECE9") if chosen else SLATE, False, TA_CENTER, leading=14)
para(c, "Recommendation: approve the Growth envelope in stages, releasing production and media spend only as readiness gates pass.", 42, 67, 636, 30, 9.5, SLATE)
c.showPage()

# 23 team
base(c, 23, "Launch ownership", "One accountable owner per outcome")
rows = [
    ["OUTCOME", "ACCOUNTABLE", "CORE RESPONSIBILITY"],
    ["Launch decision", "Founder / CEO", "Scope, message, budget and final go/no-go"],
    ["Product readiness", "Engineering lead", "Release gate, incidents, rollback and monitoring"],
    ["Church activation", "Church success lead", "Applications, setup, training and day-30 reviews"],
    ["Campaign", "Marketing lead", "Content, media, events, CRM and reporting"],
    ["Finance + compliance", "Finance owner", "Settlement, reconciliation, disclosures and records"],
    ["Sunday operations", "Launch commander", "Live runbook, duty roster and escalation"],
]
tbl = Table(rows, colWidths=[145, 135, 340], rowHeights=[28] + [38] * 6)
tbl.setStyle(TableStyle([
    ("BACKGROUND", (0, 0), (-1, 0), NAVY), ("TEXTCOLOR", (0, 0), (-1, 0), white),
    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
    ("FONTNAME", (0, 1), (1, -1), "Helvetica-Bold"),
    ("FONTSIZE", (0, 0), (-1, -1), 8.5), ("LEADING", (0, 0), (-1, -1), 10.5),
    ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
    ("ROWBACKGROUNDS", (0, 1), (-1, -1), [white, PALE]),
    ("GRID", (0, 0), (-1, -1), 0.5, LINE),
    ("LEFTPADDING", (0, 0), (-1, -1), 8), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
]))
tbl.wrapOn(c, 620, 270)
tbl.drawOn(c, 50, 62)
c.showPage()

# 24 risks
base(c, 24, "Launch risks and controls", "What could break trust")
risks = [
    ("Product incident", "Run strict gate, low-value payment rehearsal, live monitoring and rollback."),
    ("Demand before capacity", "Cap the cohort; add churches only when support and stability gates remain green."),
    ("Unproven claims", "Use measured figures and named proof only with permission."),
    ("Low-quality leads", "Target decision-makers; qualify church size, urgency, finance owner and timing."),
    ("Campaign fragmentation", "One message house, one landing page, one CRM source of truth."),
    ("Weak follow-through", "Every lead has an owner, next action and review date."),
]
for i, (t, b) in enumerate(risks):
    x = 42 + (i % 2) * 326
    y = 226 - (i // 2) * 80
    rr(c, x, y, 306, 62, PALE, 10)
    c.setFillColor(CORAL if i < 2 else SAND)
    c.rect(x, y, 6, 62, fill=1, stroke=0)
    para(c, t, x + 18, y + 50, 105, 21, 9.5, NAVY, True)
    para(c, b, x + 125, y + 51, 164, 41, 8.5, SLATE, leading=10.5)
c.showPage()

# 25 go/no-go
base(c, 25, "The public launch is earned", "Go / no-go decision")
go = [
    "Three churches complete a live weekly operating cycle.",
    "Seven consecutive days of clean production gates.",
    "No unresolved critical payment, settlement or data-isolation defects.",
    "Reconciliation completes without database intervention.",
    "Support coverage can absorb the next cohort.",
    "At least one church approves a factual testimonial or case study.",
]
rr(c, 42, 75, 636, 225, MINT, 16)
pill(c, "GO ONLY WHEN ALL SIX ARE TRUE", 62, 258, 205, TEAL)
for i, item in enumerate(go):
    x = 64 + (i % 2) * 300
    y = 218 - (i // 2) * 52
    c.setStrokeColor(TEAL_DARK)
    c.setLineWidth(1.5)
    c.rect(x, y, 15, 15, fill=0, stroke=1)
    para(c, item, x + 25, y + 16, 252, 40, 9.5, NAVY, True, leading=11.5)
c.showPage()

# 26 close
c.setFillColor(NAVY)
c.rect(0, 0, W, H, fill=1, stroke=0)
c.setFillColor(TEAL)
c.circle(620, 340, 170, fill=1, stroke=0)
c.setFillColor(NAVY_2)
c.circle(640, 340, 128, fill=1, stroke=0)
logo(c, 54, 331, light_bg=False)
para(c, "One Church.<br/>One Financial Future.", 54, 276, 430, 100, 32, white, True, leading=36)
para(c, "Build trust. Prove the weekly loop. Grow with evidence.", 54, 157, 430, 38, 14, HexColor("#D7ECE9"), True)
pill(c, "NEXT: APPROVE THE FOUNDING CHURCHES CAMPAIGN", 54, 78, 340, SAND, NAVY)
para(c, "Strategy version 1.0  |  20 August 2026", 54, 51, 300, 20, 8.5, white)
c.showPage()

c.save()
print(OUT)
