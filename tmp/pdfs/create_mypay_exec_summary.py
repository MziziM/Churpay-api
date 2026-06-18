from pathlib import Path
from html import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph


ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "output" / "pdf" / "ChurPay_MyxPay_Executive_Summary.pdf"

BLACK = colors.HexColor("#000000")
SURFACE = colors.HexColor("#0E0F11")
ELEVATED = colors.HexColor("#1A1B1F")
TEAL = colors.HexColor("#09A895")
TEAL_BRIGHT = colors.HexColor("#0DC5AE")
TEAL_DARK = colors.HexColor("#067F72")
INK = colors.HexColor("#050505")
MUTED = colors.HexColor("#5C6260")
FAINT = colors.HexColor("#E7ECEA")
PAPER = colors.HexColor("#F6F7F6")
TEAL_SOFT = colors.HexColor("#E9F8F5")
WHITE = colors.white


def register_fonts():
    font_dir = ROOT / "assets" / "fonts"
    pdfmetrics.registerFont(TTFont("Codec", str(font_dir / "CodecPro-Regular.ttf")))
    pdfmetrics.registerFont(TTFont("CodecBold", str(font_dir / "CodecPro-Bold.ttf")))
    pdfmetrics.registerFont(TTFont("CodecExtraBold", str(font_dir / "CodecPro-ExtraBold.ttf")))


def para(c, text, x, y, width, style):
    p = Paragraph(escape(text).replace("\n", "<br/>"), style)
    _, height = p.wrap(width, 1000)
    p.drawOn(c, x, y - height)
    return y - height


def heading(c, text, x, y, width, style):
    c.setFillColor(TEAL)
    c.roundRect(x, y - 4, 16, 4, 2, fill=1, stroke=0)
    return para(c, text, x + 22, y + 1, width - 22, style) - 6


def bullet(c, text, x, y, width, style, color=TEAL):
    c.setFillColor(color)
    c.circle(x + 3, y - 5.5, 2.4, fill=1, stroke=0)
    return para(c, text, x + 12, y, width - 12, style) - 3


def card(c, x, y, w, h, label, value):
    c.setFillColor(WHITE)
    c.setStrokeColor(FAINT)
    c.setLineWidth(0.8)
    c.roundRect(x, y - h, w, h, 8, fill=1, stroke=1)
    c.setFillColor(TEAL_DARK)
    c.setFont("CodecBold", 6.8)
    c.drawString(x + 12, y - 17, label.upper())
    c.setFillColor(INK)
    c.setFont("CodecExtraBold", 11)
    lines = value.split("\n")
    for i, line in enumerate(lines):
        c.drawString(x + 12, y - 34 - (i * 12), line)


def draw_pdf():
    register_fonts()
    OUT.parent.mkdir(parents=True, exist_ok=True)

    c = canvas.Canvas(str(OUT), pagesize=A4)
    w, h = A4
    margin = 38
    body_w = w - (margin * 2)

    c.setTitle("ChurPay x MyxPay Executive Summary")
    c.setAuthor("ChurPay")

    c.setFillColor(PAPER)
    c.rect(0, 0, w, h, fill=1, stroke=0)

    # Header
    header_h = 176
    c.setFillColor(BLACK)
    c.rect(0, h - header_h, w, header_h, fill=1, stroke=0)
    c.setFillColor(TEAL)
    c.rect(0, h - header_h, 9, header_h, fill=1, stroke=0)
    c.setFillColor(SURFACE)
    c.roundRect(w - 178, h - 132, 210, 112, 18, fill=1, stroke=0)
    c.setFillColor(TEAL)
    c.roundRect(w - 126, h - 118, 92, 92, 46, fill=1, stroke=0)
    c.setFillColor(BLACK)
    c.roundRect(w - 106, h - 98, 52, 52, 26, fill=1, stroke=0)

    logo_path = ROOT / "assets" / "churpay-logo-light.png"
    if not logo_path.exists():
        logo_path = ROOT / "assets" / "churpay-brandheader-light-4x.png"
    if logo_path.exists():
        c.drawImage(ImageReader(str(logo_path)), margin, h - 58, width=250, height=52.0, mask="auto")

    c.setFillColor(colors.HexColor("#D8F8F4"))
    c.setFont("CodecBold", 8.5)
    c.drawRightString(w - margin, h - 35, "For Analytics X / MyxPay")

    c.setFillColor(WHITE)
    c.setFont("CodecExtraBold", 25.5)
    c.drawString(margin, h - 103, "ChurPay x MyxPay")
    c.setFont("CodecBold", 12.2)
    c.setFillColor(colors.HexColor("#BFF1EA"))
    c.drawString(margin, h - 125, "Strategic infrastructure partnership")

    subtitle = (
        "A focused route for bringing recurring church and non-profit payment volume "
        "onto localized acquiring, terminal, settlement, and split-fee infrastructure."
    )
    header_style = ParagraphStyle(
        "HeaderSub",
        fontName="Codec",
        fontSize=8.6,
        leading=11.3,
        textColor=colors.HexColor("#F1FAF8"),
    )
    para(c, subtitle, margin, h - 142, 372, header_style)

    # Styles
    section_style = ParagraphStyle(
        "Section",
        fontName="CodecExtraBold",
        fontSize=10.2,
        leading=12,
        textColor=INK,
        spaceAfter=4,
    )
    body_style = ParagraphStyle(
        "Body",
        fontName="Codec",
        fontSize=8.35,
        leading=10.7,
        textColor=INK,
    )
    small_style = ParagraphStyle(
        "Small",
        fontName="Codec",
        fontSize=7.7,
        leading=9.6,
        textColor=MUTED,
    )
    bullet_style = ParagraphStyle(
        "Bullet",
        fontName="Codec",
        fontSize=8.1,
        leading=10.2,
        textColor=INK,
    )
    label_style = ParagraphStyle(
        "Label",
        fontName="CodecBold",
        fontSize=7.4,
        leading=9,
        textColor=TEAL_DARK,
    )

    # Summary cards
    y = h - header_h - 21
    card_w = (body_w - 18) / 3
    card(c, margin, y, card_w, 58, "Target segment", "Churches,\nNPOs, communities")
    card(c, margin + card_w + 9, y, card_w, 58, "Core flow", "Giving, events,\nprojects, payouts")
    card(c, margin + (card_w + 9) * 2, y, card_w, 58, "Integration fit", "Terminal APIs,\nrails, fee splits")

    # Main body
    left_x = margin
    left_w = 328
    right_x = margin + left_w + 22
    right_w = body_w - left_w - 22
    y_left = y - 81

    y_left = heading(c, "Executive Summary", left_x, y_left, left_w, section_style)
    summary = (
        "ChurPay is a South African B2B2C financial operating layer for churches and "
        "faith-based non-profits. The platform digitizes tithes, offerings, fund-specific "
        "campaigns, events, cash reconciliation, donor records, member communications, "
        "and admin reporting in one church-ready workflow."
    )
    y_left = para(c, summary, left_x, y_left, left_w, body_style) - 9

    compliance = (
        "ChurPay is non-custodial by design. Payment authorization, settlement, bank "
        "verification, and core regulated rails sit with licensed partners, while ChurPay "
        "owns the vertical software, user experience, merchant workflow, and operational "
        "reporting layer."
    )
    y_left = para(c, compliance, left_x, y_left, left_w, body_style) - 14

    y_left = heading(c, "Why This Market Matters", left_x, y_left, left_w, section_style)
    y_left = bullet(c, "Churches collect repeat weekly and monthly contributions, creating predictable payment behavior and lower churn than many retail categories.", left_x, y_left, left_w, bullet_style)
    y_left = bullet(c, "Most providers treat churches as generic e-commerce merchants; ChurPay packages the vertical with onboarding, fund allocation, reconciliation, and pastoral operations.", left_x, y_left, left_w, bullet_style)
    y_left = bullet(c, "In-foyer giving, QR campaigns, event tickets, and project fundraising create a natural bridge between digital checkout and Android POS terminal experiences.", left_x, y_left, left_w, bullet_style)

    y_left -= 10
    y_left = heading(c, "What ChurPay Brings", left_x, y_left, left_w, section_style)
    y_left = bullet(c, "A purpose-built church admin dashboard, member giving app, public giving links, receipts, statements, and fund-level reporting.", left_x, y_left, left_w, bullet_style)
    y_left = bullet(c, "A provider-agnostic payments architecture designed to add a new acquiring partner through a focused adapter, not a rebuild.", left_x, y_left, left_w, bullet_style)
    y_left = bullet(c, "A trust-led distribution path into South African churches and faith-based NPOs that need reliable local support, transparent settlement, and simple reconciliation.", left_x, y_left, left_w, bullet_style)

    # Right panel
    panel_top = y - 81
    panel_h = 407
    c.setFillColor(colors.HexColor("#FFFFFF"))
    c.setStrokeColor(FAINT)
    c.roundRect(right_x - 10, panel_top - panel_h + 12, right_w + 20, panel_h, 10, fill=1, stroke=1)

    y_right = panel_top - 8
    y_right = para(c, "MYXPAY ALIGNMENT", right_x, y_right, right_w, label_style) - 7
    y_right = bullet(c, "Merchant acquiring, settlement, and clearing rails for ChurPay church merchants.", right_x, y_right, right_w, bullet_style, color=BLACK)
    y_right = bullet(c, "Certified Android POS hardware deployed into church foyers and events.", right_x, y_right, right_w, bullet_style, color=BLACK)
    y_right = bullet(c, "Terminal APIs powering a white-labeled ChurPay giving and payment interface.", right_x, y_right, right_w, bullet_style, color=BLACK)
    y_right = bullet(c, "Split-fee routing and reporting for platform economics, church settlement, and audit trails.", right_x, y_right, right_w, bullet_style, color=BLACK)

    y_right -= 11
    y_right = para(c, "PILOT SHAPE", right_x, y_right, right_w, label_style) - 7
    pilot_lines = [
        "1. Confirm API fit, settlement model, and merchant onboarding requirements.",
        "2. Implement MyxPay as a primary processing adapter inside ChurPay.",
        "3. Deploy a small POS and digital giving pilot with selected churches.",
        "4. Review transaction quality, support load, reconciliation, and rollout economics.",
    ]
    for line in pilot_lines:
        y_right = para(c, line, right_x, y_right, right_w, small_style) - 4

    y_right -= 8
    c.setFillColor(TEAL_SOFT)
    c.setStrokeColor(colors.HexColor("#BFECE5"))
    c.roundRect(right_x, y_right - 91, right_w, 91, 8, fill=1, stroke=1)
    c.setFillColor(TEAL_DARK)
    c.setFont("CodecExtraBold", 8)
    c.drawString(right_x + 12, y_right - 17, "THE ASK")
    ask_style = ParagraphStyle(
        "Ask",
        fontName="CodecBold",
        fontSize=9.2,
        leading=11.4,
        textColor=INK,
    )
    para(
        c,
        "Schedule a 10-minute introductory call with the MyxPay partnerships team to align on rails, terminals, fee routing, and a pilot path.",
        right_x + 12,
        y_right - 29,
        right_w - 24,
        ask_style,
    )

    # Bottom CTA/footer
    footer_h = 84
    c.setFillColor(BLACK)
    c.roundRect(margin, 34, body_w, footer_h, 12, fill=1, stroke=0)
    footer_head_style = ParagraphStyle(
        "FooterHead",
        fontName="CodecExtraBold",
        fontSize=10.6,
        leading=12.4,
        textColor=WHITE,
    )
    para(
        c,
        "Route qualified community payment volume through local infrastructure built for settlement, terminals, and partner support.",
        margin + 18,
        96,
        body_w - 36,
        footer_head_style,
    )
    footer_style = ParagraphStyle(
        "Footer",
        fontName="Codec",
        fontSize=8.2,
        leading=10.4,
        textColor=colors.HexColor("#DFF7F4"),
    )
    para(
        c,
        "Mzwakhe Mzizi, CEO, ChurPay (Pty) Ltd | churpayonline@gmail.com | support@churpay.com | churpay.com",
        margin + 18,
        57,
        body_w - 36,
        footer_style,
    )

    # Fine print
    c.setFillColor(MUTED)
    c.setFont("Codec", 6.4)
    c.drawRightString(w - margin, 20, "Discussion draft - prepared for Analytics X / MyxPay")

    c.showPage()
    c.save()


if __name__ == "__main__":
    draw_pdf()
    print(OUT)
