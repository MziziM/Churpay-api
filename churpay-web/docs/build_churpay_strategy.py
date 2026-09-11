#!/usr/bin/env python3
"""Build the Churpay strategic business plan and roadmap DOCX."""

from __future__ import annotations

import math
import os
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageEnhance, ImageFont
from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_ALIGN_VERTICAL
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK, WD_TAB_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.opc.constants import RELATIONSHIP_TYPE as RT
from docx.shared import Inches, Pt, RGBColor, Twips


ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = ROOT / "churpay-web" / "docs"
OUT_PATH = DOCS_DIR / "Churpay-Strategic-Business-Plan-2026-2030.docx"
QA_DIR = DOCS_DIR / "qa-strategy"
ASSET_DIR = QA_DIR / "assets"
LOGO_PATH = ROOT / "churpay-web" / "public" / "assets" / "brand" / "churpay-logo.png"
VISION_PATH = ROOT / "churpay-web" / "public" / "assets" / "marketing" / "churpay-vision-stewardship.png"

SKILL_DIR = Path("/Users/mzizimzwakhe/.codex/plugins/cache/openai-primary-runtime/documents/26.715.12143/skills/documents")
sys.path.insert(0, str(SKILL_DIR / "scripts"))
from table_geometry import apply_table_geometry, column_widths_from_weights  # noqa: E402


TEAL = RGBColor(9, 168, 149)
TEAL_DARK = RGBColor(4, 91, 81)
TEAL_LIGHT = "EAF7F4"
INK = RGBColor(7, 17, 15)
GRAY = RGBColor(82, 96, 92)
MUTED = RGBColor(111, 124, 120)
WHITE = RGBColor(255, 255, 255)
LIGHT_GRAY = "F2F4F3"
MID_GRAY = "D7DFDC"
RISK_RED = RGBColor(155, 28, 28)
CAUTION = RGBColor(122, 90, 0)
FONT = "Calibri"
CONTENT_WIDTH_DXA = 9360


def set_cell_shading(cell, fill: str) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = tc_pr.find(qn("w:shd"))
    if shd is None:
        shd = OxmlElement("w:shd")
        tc_pr.append(shd)
    shd.set(qn("w:fill"), fill)


def set_cell_border(cell, color="D7DFDC", size="6") -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_borders = tc_pr.find(qn("w:tcBorders"))
    if tc_borders is None:
        tc_borders = OxmlElement("w:tcBorders")
        tc_pr.append(tc_borders)
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        node = tc_borders.find(qn(f"w:{edge}"))
        if node is None:
            node = OxmlElement(f"w:{edge}")
            tc_borders.append(node)
        node.set(qn("w:val"), "single")
        node.set(qn("w:sz"), size)
        node.set(qn("w:color"), color)


def set_repeat_table_header(row) -> None:
    tr_pr = row._tr.get_or_add_trPr()
    tbl_header = OxmlElement("w:tblHeader")
    tbl_header.set(qn("w:val"), "true")
    tr_pr.append(tbl_header)


def prevent_row_split(row) -> None:
    """Keep a table row intact when Word paginates the document."""
    tr_pr = row._tr.get_or_add_trPr()
    cant_split = OxmlElement("w:cantSplit")
    cant_split.set(qn("w:val"), "true")
    tr_pr.append(cant_split)


def set_run_font(run, size=11, color=INK, bold=None, italic=None, name=FONT) -> None:
    run.font.name = name
    run._element.get_or_add_rPr().rFonts.set(qn("w:ascii"), name)
    run._element.get_or_add_rPr().rFonts.set(qn("w:hAnsi"), name)
    run.font.size = Pt(size)
    run.font.color.rgb = color
    if bold is not None:
        run.bold = bold
    if italic is not None:
        run.italic = italic


def set_para_format(p, before=0, after=6, line=1.10, keep=False) -> None:
    pf = p.paragraph_format
    pf.space_before = Pt(before)
    pf.space_after = Pt(after)
    pf.line_spacing = line
    if keep:
        pf.keep_with_next = True


def add_hyperlink(paragraph, text: str, url: str, color=TEAL_DARK, underline=True):
    part = paragraph.part
    rid = part.relate_to(url, RT.HYPERLINK, is_external=True)
    hyperlink = OxmlElement("w:hyperlink")
    hyperlink.set(qn("r:id"), rid)
    new_run = OxmlElement("w:r")
    r_pr = OxmlElement("w:rPr")
    r_fonts = OxmlElement("w:rFonts")
    r_fonts.set(qn("w:ascii"), FONT)
    r_fonts.set(qn("w:hAnsi"), FONT)
    r_pr.append(r_fonts)
    c = OxmlElement("w:color")
    c.set(qn("w:val"), str(color))
    r_pr.append(c)
    sz = OxmlElement("w:sz")
    sz.set(qn("w:val"), "20")
    r_pr.append(sz)
    if underline:
        u = OxmlElement("w:u")
        u.set(qn("w:val"), "single")
        r_pr.append(u)
    new_run.append(r_pr)
    text_node = OxmlElement("w:t")
    text_node.text = text
    new_run.append(text_node)
    hyperlink.append(new_run)
    paragraph._p.append(hyperlink)
    return hyperlink


def add_page_field(paragraph) -> None:
    run = paragraph.add_run()
    fld_begin = OxmlElement("w:fldChar")
    fld_begin.set(qn("w:fldCharType"), "begin")
    instr = OxmlElement("w:instrText")
    instr.set(qn("xml:space"), "preserve")
    instr.text = " PAGE "
    fld_sep = OxmlElement("w:fldChar")
    fld_sep.set(qn("w:fldCharType"), "separate")
    text = OxmlElement("w:t")
    text.text = "1"
    fld_end = OxmlElement("w:fldChar")
    fld_end.set(qn("w:fldCharType"), "end")
    for node in (fld_begin, instr, fld_sep, text, fld_end):
        run._r.append(node)
    set_run_font(run, size=9, color=MUTED)


def add_page_number_footer(section) -> None:
    footer = section.footer
    p = footer.paragraphs[0]
    p.clear()
    p.paragraph_format.space_before = Pt(0)
    p.paragraph_format.space_after = Pt(0)
    p.paragraph_format.tab_stops.add_tab_stop(Inches(6.5), WD_TAB_ALIGNMENT.RIGHT)
    left = p.add_run("churpay.com  |  Confidential working document")
    set_run_font(left, size=8.5, color=MUTED)
    p.add_run("\t")
    label = p.add_run("Page ")
    set_run_font(label, size=8.5, color=MUTED)
    add_page_field(p)


def add_running_header(section) -> None:
    header = section.header
    p = header.paragraphs[0]
    p.clear()
    p.paragraph_format.space_before = Pt(0)
    p.paragraph_format.space_after = Pt(0)
    p.paragraph_format.tab_stops.add_tab_stop(Inches(6.5), WD_TAB_ALIGNMENT.RIGHT)
    r = p.add_run("CHURPAY  |  STRATEGIC BUSINESS PLAN 2026-2030")
    set_run_font(r, size=8.5, color=MUTED, bold=True)
    p.add_run("\t")
    r = p.add_run("CONFIDENTIAL")
    set_run_font(r, size=8.5, color=TEAL_DARK, bold=True)


def ensure_numbering(doc: Document):
    numbering = doc.part.numbering_part.element

    def next_id(tag, attr):
        vals = []
        for node in numbering.findall(qn(tag)):
            value = node.get(qn(attr))
            if value is not None:
                vals.append(int(value))
        return max(vals, default=0) + 1

    def add_definition(fmt: str, text: str, marker_at=360, text_at=720, hanging=360):
        abstract_id = next_id("w:abstractNum", "w:abstractNumId")
        abstract = OxmlElement("w:abstractNum")
        abstract.set(qn("w:abstractNumId"), str(abstract_id))
        multi = OxmlElement("w:multiLevelType")
        multi.set(qn("w:val"), "singleLevel")
        abstract.append(multi)
        lvl = OxmlElement("w:lvl")
        lvl.set(qn("w:ilvl"), "0")
        start = OxmlElement("w:start")
        start.set(qn("w:val"), "1")
        num_fmt = OxmlElement("w:numFmt")
        num_fmt.set(qn("w:val"), fmt)
        lvl_text = OxmlElement("w:lvlText")
        lvl_text.set(qn("w:val"), text)
        suff = OxmlElement("w:suff")
        suff.set(qn("w:val"), "tab")
        p_pr = OxmlElement("w:pPr")
        tabs = OxmlElement("w:tabs")
        tab = OxmlElement("w:tab")
        tab.set(qn("w:val"), "num")
        tab.set(qn("w:pos"), str(text_at))
        tabs.append(tab)
        ind = OxmlElement("w:ind")
        ind.set(qn("w:left"), str(text_at))
        ind.set(qn("w:hanging"), str(hanging))
        spacing = OxmlElement("w:spacing")
        spacing.set(qn("w:after"), "160")
        spacing.set(qn("w:line"), "280")
        spacing.set(qn("w:lineRule"), "auto")
        p_pr.extend([tabs, ind, spacing])
        lvl.extend([start, num_fmt, lvl_text, suff, p_pr])
        abstract.append(lvl)
        numbering.append(abstract)

        num_id = next_id("w:num", "w:numId")
        num = OxmlElement("w:num")
        num.set(qn("w:numId"), str(num_id))
        abs_id = OxmlElement("w:abstractNumId")
        abs_id.set(qn("w:val"), str(abstract_id))
        num.append(abs_id)
        numbering.append(num)
        return num_id

    return add_definition("bullet", "\u2022"), add_definition("decimal", "%1.")


def apply_num(paragraph, num_id: int) -> None:
    p_pr = paragraph._p.get_or_add_pPr()
    num_pr = p_pr.find(qn("w:numPr"))
    if num_pr is None:
        num_pr = OxmlElement("w:numPr")
        p_pr.append(num_pr)
    ilvl = OxmlElement("w:ilvl")
    ilvl.set(qn("w:val"), "0")
    nid = OxmlElement("w:numId")
    nid.set(qn("w:val"), str(num_id))
    num_pr.extend([ilvl, nid])


def add_bullet(doc, text: str, num_id: int, bold_prefix: str | None = None):
    p = doc.add_paragraph()
    apply_num(p, num_id)
    set_para_format(p, after=6, line=1.167)
    if bold_prefix and text.startswith(bold_prefix):
        r = p.add_run(bold_prefix)
        set_run_font(r, bold=True)
        r = p.add_run(text[len(bold_prefix):])
        set_run_font(r)
    else:
        r = p.add_run(text)
        set_run_font(r)
    return p


def add_number(doc, text: str, num_id: int):
    p = doc.add_paragraph()
    apply_num(p, num_id)
    set_para_format(p, after=6, line=1.167)
    r = p.add_run(text)
    set_run_font(r)
    return p


def add_body(doc, text: str, bold_lead: str | None = None, italic=False, color=INK, after=6):
    p = doc.add_paragraph()
    set_para_format(p, after=after, line=1.10)
    if bold_lead and text.startswith(bold_lead):
        r = p.add_run(bold_lead)
        set_run_font(r, bold=True, color=color)
        r = p.add_run(text[len(bold_lead):])
        set_run_font(r, italic=italic, color=color)
    else:
        r = p.add_run(text)
        set_run_font(r, italic=italic, color=color)
    return p


def add_small(doc, text: str, italic=False, color=MUTED, after=4):
    p = doc.add_paragraph()
    set_para_format(p, after=after, line=1.05)
    r = p.add_run(text)
    set_run_font(r, size=9, italic=italic, color=color)
    return p


def add_heading(doc, text: str, level=1, new_page=False):
    if new_page and len(doc.paragraphs) > 0:
        doc.add_page_break()
    p = doc.add_paragraph(style=f"Heading {level}")
    p.add_run(text)
    return p


def add_kicker(doc, text: str, after=5):
    p = doc.add_paragraph()
    set_para_format(p, after=after, line=1.0, keep=True)
    r = p.add_run(text.upper())
    set_run_font(r, size=9.5, color=TEAL, bold=True)
    r.font.letter_spacing = Pt(1.2) if hasattr(r.font, "letter_spacing") else None
    return p


def add_callout(doc, label: str, text: str, fill=TEAL_LIGHT, label_color=TEAL_DARK):
    p = doc.add_paragraph()
    set_para_format(p, before=4, after=10, line=1.10)
    p_pr = p._p.get_or_add_pPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:fill"), fill)
    p_pr.append(shd)
    p_bdr = OxmlElement("w:pBdr")
    left = OxmlElement("w:left")
    left.set(qn("w:val"), "single")
    left.set(qn("w:sz"), "24")
    left.set(qn("w:space"), "10")
    left.set(qn("w:color"), "09A895")
    p_bdr.append(left)
    p_pr.append(p_bdr)
    ind = OxmlElement("w:ind")
    ind.set(qn("w:left"), "180")
    ind.set(qn("w:right"), "120")
    p_pr.append(ind)
    r = p.add_run(f"{label}: ")
    set_run_font(r, size=10.5, bold=True, color=label_color)
    r = p.add_run(text)
    set_run_font(r, size=10.5, color=INK)
    return p


def add_table(doc, headers, rows, weights, header_fill="09A895", font_size=9.3, alignments=None):
    table = doc.add_table(rows=1, cols=len(headers))
    table.style = "Table Grid"
    hdr = table.rows[0]
    set_repeat_table_header(hdr)
    prevent_row_split(hdr)
    for i, header in enumerate(headers):
        cell = hdr.cells[i]
        set_cell_shading(cell, header_fill)
        set_cell_border(cell, color="D7DFDC")
        cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
        p = cell.paragraphs[0]
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        set_para_format(p, before=2, after=2, line=1.0)
        r = p.add_run(str(header))
        set_run_font(r, size=9, color=WHITE, bold=True)
    for row_idx, row in enumerate(rows):
        added_row = table.add_row()
        prevent_row_split(added_row)
        cells = added_row.cells
        for i, value in enumerate(row):
            cell = cells[i]
            if row_idx % 2 == 1:
                set_cell_shading(cell, "F7F9F8")
            set_cell_border(cell, color="D7DFDC")
            cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
            p = cell.paragraphs[0]
            p.alignment = (alignments[i] if alignments else WD_ALIGN_PARAGRAPH.LEFT)
            set_para_format(p, before=1, after=1, line=1.0)
            r = p.add_run(str(value))
            set_run_font(r, size=font_size, color=INK)
    widths = column_widths_from_weights(weights, CONTENT_WIDTH_DXA)
    apply_table_geometry(table, widths)
    for row in table.rows:
        row.height = None
    after = doc.add_paragraph()
    after.paragraph_format.space_after = Pt(2)
    return table


def add_source_line(doc, source_id: str, title: str, url: str):
    p = doc.add_paragraph()
    set_para_format(p, after=5, line=1.05)
    r = p.add_run(f"{source_id}  {title}. ")
    set_run_font(r, size=9.2, color=INK, bold=True)
    add_hyperlink(p, "Open official source", url)
    return p


def set_last_picture_alt(doc: Document, title: str, description: str) -> None:
    shape = doc.inline_shapes[-1]
    shape._inline.docPr.set("title", title)
    shape._inline.docPr.set("descr", description)


def crop_cover_image(source: Path, target: Path) -> None:
    img = Image.open(source).convert("RGB")
    target_ratio = 6.5 / 3.15
    ratio = img.width / img.height
    if ratio < target_ratio:
        new_h = int(img.width / target_ratio)
        top = max(0, int(img.height * 0.18))
        top = min(top, img.height - new_h)
        img = img.crop((0, top, img.width, top + new_h))
    else:
        new_w = int(img.height * target_ratio)
        left = (img.width - new_w) // 2
        img = img.crop((left, 0, left + new_w, img.height))
    img = ImageEnhance.Contrast(img).enhance(1.03)
    img.resize((1950, 945), Image.Resampling.LANCZOS).save(target, quality=93)


def create_financial_chart(path: Path) -> None:
    years = ["Y1", "Y2", "Y3", "Y4", "Y5"]
    revenue = [2.25, 7.20, 18.70, 47.50, 110.00]
    ebitda = [-4.70, -5.40, -5.10, 2.20, 26.40]
    width, height = 1584, 756
    image = Image.new("RGB", (width, height), "white")
    draw = ImageDraw.Draw(image)
    font_path = Path("/System/Library/Fonts/Supplemental/Arial.ttf")
    bold_path = Path("/System/Library/Fonts/Supplemental/Arial Bold.ttf")
    try:
        title_font = ImageFont.truetype(str(bold_path), 34)
        body_font = ImageFont.truetype(str(font_path), 23)
        small_font = ImageFont.truetype(str(font_path), 20)
        small_bold = ImageFont.truetype(str(bold_path), 20)
    except OSError:
        title_font = body_font = small_font = small_bold = ImageFont.load_default()

    draw.text((92, 45), "Illustrative base-case revenue and EBITDA path", fill="#07110F", font=title_font)
    draw.rounded_rectangle((92, 112, 116, 136), radius=4, fill="#09A895")
    draw.text((128, 108), "Revenue", fill="#07110F", font=body_font)
    draw.line((270, 124, 310, 124), fill="#07110F", width=5)
    draw.ellipse((287, 115, 305, 133), fill="#07110F")
    draw.text((324, 108), "EBITDA", fill="#07110F", font=body_font)

    left, top, right, bottom = 125, 180, 1500, 650
    y_min, y_max = -15.0, 120.0

    def y_pos(value):
        return bottom - int((value - y_min) / (y_max - y_min) * (bottom - top))

    for tick in [0, 25, 50, 75, 100]:
        y = y_pos(tick)
        draw.line((left, y, right, y), fill="#DDE5E2", width=2)
        label = str(tick)
        box = draw.textbbox((0, 0), label, font=small_font)
        draw.text((left - 18 - (box[2] - box[0]), y - 12), label, fill="#596562", font=small_font)
    zero_y = y_pos(0)
    draw.line((left, zero_y, right, zero_y), fill="#9DAAA6", width=3)

    slot = (right - left) / len(years)
    centers = [left + slot * (i + 0.5) for i in range(len(years))]
    bar_width = 112
    for x, yr, val in zip(centers, years, revenue):
        y = y_pos(val)
        draw.rounded_rectangle((int(x - bar_width/2), y, int(x + bar_width/2), zero_y), radius=7, fill="#09A895")
        label = f"{val:.1f}"
        box = draw.textbbox((0, 0), label, font=small_bold)
        draw.text((x - (box[2]-box[0])/2, y - 30), label, fill="#047568", font=small_bold)
        box = draw.textbbox((0, 0), yr, font=body_font)
        draw.text((x - (box[2]-box[0])/2, bottom + 22), yr, fill="#07110F", font=body_font)

    points = [(int(x), y_pos(val)) for x, val in zip(centers, ebitda)]
    draw.line(points, fill="#07110F", width=6)
    for (x, y), val in zip(points, ebitda):
        draw.ellipse((x-9, y-9, x+9, y+9), fill="#07110F")
        label = f"{val:.1f}"
        box = draw.textbbox((0, 0), label, font=small_bold)
        label_y = y + 16 if val < 0 else y - 34
        draw.text((x - (box[2]-box[0])/2, label_y), label, fill="#07110F", font=small_bold)

    draw.text((32, 370), "R million", fill="#596562", font=small_font)
    image.save(path, quality=94)


def build_document() -> Path:
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    ASSET_DIR.mkdir(parents=True, exist_ok=True)
    cover_path = ASSET_DIR / "cover-crop.jpg"
    chart_path = ASSET_DIR / "financial-plan.png"
    crop_cover_image(VISION_PATH, cover_path)
    create_financial_chart(chart_path)

    doc = Document()
    section = doc.sections[0]
    section.page_width = Inches(8.5)
    section.page_height = Inches(11)
    section.top_margin = Inches(1.0)
    section.bottom_margin = Inches(1.0)
    section.left_margin = Inches(1.0)
    section.right_margin = Inches(1.0)
    section.header_distance = Inches(0.492)
    section.footer_distance = Inches(0.492)
    section.different_first_page_header_footer = True
    add_running_header(section)
    add_page_number_footer(section)

    styles = doc.styles
    normal = styles["Normal"]
    normal.font.name = FONT
    normal._element.rPr.rFonts.set(qn("w:ascii"), FONT)
    normal._element.rPr.rFonts.set(qn("w:hAnsi"), FONT)
    normal.font.size = Pt(11)
    normal.font.color.rgb = INK
    normal.paragraph_format.space_before = Pt(0)
    normal.paragraph_format.space_after = Pt(6)
    normal.paragraph_format.line_spacing = 1.10

    heading_specs = {
        "Heading 1": (16, TEAL, 16, 8),
        "Heading 2": (13, TEAL_DARK, 12, 6),
        "Heading 3": (12, TEAL_DARK, 8, 4),
    }
    for style_name, (size, color, before, after) in heading_specs.items():
        style = styles[style_name]
        style.font.name = FONT
        style._element.rPr.rFonts.set(qn("w:ascii"), FONT)
        style._element.rPr.rFonts.set(qn("w:hAnsi"), FONT)
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = color
        style.paragraph_format.space_before = Pt(before)
        style.paragraph_format.space_after = Pt(after)
        style.paragraph_format.keep_with_next = True
        style.paragraph_format.keep_together = True

    bullet_id, number_id = ensure_numbering(doc)
    _, activation_number_id = ensure_numbering(doc)

    # Cover page - editorial_cover pattern with Churpay brand override.
    if LOGO_PATH.exists():
        p = doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.LEFT
        p.paragraph_format.space_after = Pt(40)
        p.add_run().add_picture(str(LOGO_PATH), width=Inches(1.75))
        set_last_picture_alt(doc, "Churpay logo", "The Churpay wordmark in teal and black.")
    add_kicker(doc, "Strategic business plan and roadmap", after=9)
    p = doc.add_paragraph()
    set_para_format(p, after=8, line=0.95, keep=True)
    r = p.add_run("Building Africa's Christian\nfinancial home")
    set_run_font(r, size=29, color=INK, bold=True)
    p = doc.add_paragraph()
    set_para_format(p, after=24, line=1.15)
    r = p.add_run("A partner-first pathway from church financial infrastructure to Tomorrow's Bank")
    set_run_font(r, size=14, color=GRAY)
    doc.add_picture(str(cover_path), width=Inches(6.5), height=Inches(3.15))
    set_last_picture_alt(doc, "Church stewardship planning", "A pastor and church treasurer review financial records and plans for a community project.")
    p = doc.add_paragraph()
    set_para_format(p, before=14, after=2, line=1.0)
    r = p.add_run("2026-2030  |  Prepared for Churpay Leadership and Board")
    set_run_font(r, size=10.5, color=TEAL_DARK, bold=True)
    p = doc.add_paragraph()
    set_para_format(p, after=0, line=1.0)
    r = p.add_run("Confidential working document  |  22 July 2026")
    set_run_font(r, size=9.5, color=MUTED)
    doc.add_page_break()

    # Document purpose and navigation.
    add_heading(doc, "How to use this document", 1)
    add_body(doc, "This plan aligns Churpay's product, commercial, partnership and regulatory work around one staged strategy. It is designed for board decisions, investor discussions, bank-partner conversations and internal execution planning.")
    add_callout(doc, "Core recommendation", "Build the trusted Christian financial interface first. Use licensed partners for deposits, payment settlement, credit and insurance. Consider Churpay's own banking licence only after the platform has proven scale, governance, capital strength and risk discipline.")
    add_body(doc, "All financial projections are management planning assumptions, not audited forecasts. All regulatory pathways require formal South African legal advice and regulator engagement before launch.", italic=True, color=GRAY)

    add_heading(doc, "Contents", 2)
    contents_rows = [
        ("1", "Executive summary"), ("2", "Strategic identity"), ("3", "Churpay today"),
        ("4", "Problem and market opportunity"), ("5", "Business model"),
        ("6", "MoMo-informed partner-bank strategy"), ("7", "Product architecture"),
        ("8", "2026-2030 roadmap"), ("9", "Regulatory and licensing strategy"),
        ("10", "Go-to-market plan"), ("11", "Operating and technology model"),
        ("12", "Financial plan and funding"), ("13", "Governance, ethics and risk"),
        ("14", "Performance scorecard"), ("15", "First 90 days"),
        ("16", "Decisions required"), ("17", "Sources and assumptions"),
    ]
    add_table(doc, ["Section", "Topic"], contents_rows, [0.85, 5.65], font_size=9.4)

    # 1 Executive summary.
    add_heading(doc, "1. Executive summary", 1, new_page=True)
    add_kicker(doc, "The strategic thesis")
    add_body(doc, "Churpay should become the financial operating layer for African churches before it attempts to become a deposit-taking institution. The near-term business is a non-custodial church technology and payments platform. The medium-term opportunity is a Churpay-branded church account and financial-services marketplace powered by licensed partners. The long-term option is a regulated mutual, co-operative or commercial banking institution if the economics and governance support it.")
    add_callout(doc, "North Star", "Every participating church strengthens a trusted financial network in which stewardship, consistency and community impact can be seen, understood and responsibly served.")

    add_heading(doc, "What Churpay will build", 2)
    for item in [
        "A complete church financial and operational record system.",
        "A verified Church Financial Passport that packages identity, governance, cash-flow and readiness information.",
        "A Churpay Church Account powered by a licensed bank, with deposits legally held by that bank.",
        "Partner-provided finance for vehicles, solar, equipment, renovations and ministry working capital.",
        "Optional savings, insurance, remittance and financial education for pastors, employees and members through licensed providers.",
        "A later banking-licence decision based on proven demand, capital, risk capability and regulatory fit.",
    ]:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Five-year strategic outcomes", 2)
    outcomes = [
        ("Trust", "Become the system of record for church giving, finance, people and governance."),
        ("Distribution", "Build an active network of churches, denominations, pastors and treasurers."),
        ("Readiness", "Turn reliable operational data into a consent-based Church Financial Passport."),
        ("Financial products", "Offer accounts and financial services through licensed partners without holding deposits."),
        ("Option value", "Reach a fact-based decision on whether Churpay should pursue its own licence."),
    ]
    add_table(doc, ["Outcome", "Definition of success"], outcomes, [1.3, 5.2], font_size=9.5)

    # 2 Strategic identity.
    add_heading(doc, "2. Strategic identity", 1)
    add_heading(doc, "Vision", 2)
    add_body(doc, "To build Africa's trusted Christian financial home - starting with churches.")
    add_heading(doc, "Mission", 2)
    add_body(doc, "Give churches the technology, records, visibility and financial connections they need to steward resources well, operate confidently and expand their community impact.")
    add_heading(doc, "Positioning", 2)
    add_body(doc, "Churpay is the church financial and operating platform that connects giving, records, governance and future financial services in one trusted ecosystem.")
    add_heading(doc, "Brand promise", 2)
    add_body(doc, "Tomorrow's Bank is a long-term vision, not a claim that Churpay is currently a licensed bank. Public communication must always distinguish the platform available today from future regulated services.")

    add_heading(doc, "Strategic principles", 2)
    principles = [
        ("Church-first", "Start with church needs, workflows and governance rather than copying consumer banking."),
        ("Partner-first", "Borrow licences, rails and capital through regulated partners before carrying balance-sheet risk."),
        ("Evidence before credit", "Build reliable records and affordability evidence before facilitating finance."),
        ("Consent and dignity", "Never use faith, giving behaviour or pastoral authority to pressure individuals into products."),
        ("Portability", "Churches retain access to their records and can change providers without losing institutional history."),
        ("Africa-ready", "Build a South African regulatory foundation that can later be adapted market by market."),
    ]
    add_table(doc, ["Principle", "Meaning"], principles, [1.35, 5.15], font_size=9.5)

    # 3 Current business.
    add_heading(doc, "3. Churpay today", 1)
    add_kicker(doc, "Current operating model")
    add_body(doc, "Churpay is currently a non-custodial software and payments platform. Paystack processes payment details and settlements, while Churpay records payment intents, provider references, receipts, fund allocations, fees, settlement status and reconciliation information. Churpay does not hold a stored member wallet balance or accept deposits.")

    add_heading(doc, "Current product tiers", 2)
    pricing_rows = [
        ("Starter", "0-99", "Free", "R2.50 + 1.5%", "Giving, QR links, receipts, members, projects and simple finance."),
        ("Growth", "100-499", "R499/mo or R4,999/yr", "R2.50 + 1.25%", "Starter plus Church Life, payroll, recurring giving, budgets, care and attendance."),
        ("Church+", "500+", "R1,499/mo or R14,999/yr", "R2.50 + 1%", "Growth plus pledges, Section 18A, audit history, advanced exports and priority support."),
    ]
    add_table(doc, ["Plan", "Members", "Subscription", "Platform fee", "Core value"], pricing_rows, [0.75, 0.7, 1.45, 1.15, 2.45], font_size=8.6)
    add_small(doc, "Payment-provider processing fees are separate. Pricing reflects the public website as at 22 July 2026. [S13]")

    add_heading(doc, "Public traction snapshot", 2)
    traction_rows = [
        ("Giving processed", "R98,478.75", "Cumulative amount returned by the live public platform-stats endpoint."),
        ("People managed", "123", "Profiles represented in the public platform metric."),
        ("Average weekly attendance", "55", "Average returned by the public platform metric."),
        ("Built in South Africa", "100%", "Current brand proof point."),
    ]
    add_table(doc, ["Metric", "Snapshot", "Interpretation"], traction_rows, [1.55, 1.15, 3.8], font_size=9.2)
    add_small(doc, "Snapshot generated 22 July 2026. These are early-stage operating indicators, not market-share claims. [S12]")

    add_heading(doc, "Current strategic strengths", 2)
    for item in [
        "A focused vertical: churches have recurring financial and operational workflows that generic payment products do not address.",
        "A connected product surface: giving, records, finance, people, attendance and governance can reinforce one another.",
        "A non-custodial starting position: Churpay can prove customer value before taking banking or credit risk.",
        "A compelling long-term narrative: each church strengthens a wider Christian financial network.",
    ]:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Current constraints", 2)
    for item in [
        "The public proof base is still small and must not be overstated.",
        "Trust acquisition is relationship-led and may require hands-on onboarding.",
        "Regulated financial products cannot be launched through marketing language alone.",
        "The banking vision requires experienced risk, compliance, security and treasury leadership.",
    ]:
        add_bullet(doc, item, bullet_id)

    # 4 Problem and opportunity.
    add_heading(doc, "4. Problem and market opportunity", 1)
    add_heading(doc, "The customer problem", 2)
    add_body(doc, "Churches place money into traditional bank accounts, but many still operate across spreadsheets, messaging groups, paper receipts and disconnected systems. Their financial consistency, governance improvements and community contribution are often difficult to demonstrate in a format that financial institutions can assess efficiently.")
    add_body(doc, "The problem is therefore not only access to finance. It is the absence of a trusted financial operating layer that turns church activity into clear, permissioned and decision-ready information.")

    add_heading(doc, "The opportunity stack", 2)
    opportunity_rows = [
        ("Software", "Giving, church operations, finance records, people and governance."),
        ("Payments", "Digital giving, recurring payments, projects, events, disbursement visibility and reconciliation."),
        ("Readiness", "Verified identity, signatories, governance, statements, affordability and project documentation."),
        ("Partner finance", "Accounts, cards, savings, insurance, credit and remittance through licensed providers."),
        ("Future institution", "A possible member-owned or commercial banking entity once the network is ready."),
    ]
    add_table(doc, ["Layer", "Value created"], opportunity_rows, [1.35, 5.15], font_size=9.5)

    add_heading(doc, "Bottom-up market sizing method", 2)
    add_body(doc, "There is no single audited national dataset used in this plan for the number of addressable churches. Management should build a verified market database from denomination lists, NPO records, regional associations and direct field research. Until then, use a transparent planning range rather than a headline market claim.")
    market_rows = [
        ("20,000 addressable organisations", "R8,400", "R168m"),
        ("50,000 addressable organisations", "R8,400", "R420m"),
        ("80,000 addressable organisations", "R8,400", "R672m"),
    ]
    add_table(doc, ["Planning universe", "Illustrative annual revenue per church", "Core-platform revenue pool"], market_rows, [2.4, 2.0, 2.1], font_size=9.1)
    add_small(doc, "Illustrative only. The calculation excludes future banking, credit, insurance and member-product revenue. The R8,400 assumption equals R700 blended monthly revenue per active church.")

    add_heading(doc, "Priority customer segments", 2)
    segment_rows = [
        ("Independent churches", "Founder-led, fast decisions, fragmented administration", "High"),
        ("Denominational congregations", "Shared governance, scalable group agreements", "High"),
        ("Large multi-campus churches", "Complex controls, high payment volume, deeper integrations", "Selective"),
        ("Christian schools and NPOs", "Related governance and collection needs", "Phase 2"),
        ("Pastors and church employees", "Payroll, savings and protection needs", "Phase 4"),
        ("Church members", "Optional personal finance and remittance", "Phase 4"),
    ]
    add_table(doc, ["Segment", "Need pattern", "Priority"], segment_rows, [1.65, 3.75, 1.1], font_size=9.1)

    # 5 Business model.
    add_heading(doc, "5. Business model", 1)
    add_heading(doc, "Revenue model by maturity", 2)
    revenue_rows = [
        ("Today", "Subscriptions", "Growth and Church+ monthly or annual plans."),
        ("Today", "Platform fees", "Tiered fixed-plus-percentage fee on successful transactions."),
        ("Phase 2", "Account programme fees", "Contracted share of eligible account, card or treasury programme economics."),
        ("Phase 3", "Credit origination/servicing", "Lawful fees earned through a registered bank or credit-provider structure."),
        ("Phase 4", "Insurance/intermediary", "Commissions through properly licensed providers and representatives."),
        ("Long term", "Banking economics", "Only if Churpay becomes appropriately licensed and capitalised."),
    ]
    add_table(doc, ["Stage", "Revenue stream", "Mechanism"], revenue_rows, [1.0, 1.65, 3.85], font_size=9.2)

    add_heading(doc, "Target unit economics", 2)
    unit_rows = [
        ("Blended monthly revenue per active church", "R625 in Year 1, rising to R917 by Year 5"),
        ("Gross margin", "58% in Year 1, rising toward 74% at scale"),
        ("Customer acquisition cost", "Below R3,000 for direct acquisition; lower through denomination partnerships"),
        ("CAC payback", "Within six months of activation"),
        ("12-month church retention", "Above 90%"),
        ("Payment activation", "At least 70% of onboarded churches processing within 60 days"),
    ]
    add_table(doc, ["Metric", "Management target"], unit_rows, [2.6, 3.9], font_size=9.4)
    add_small(doc, "Targets are planning standards, not current results. Validate them through cohort reporting before using them in investor materials.")

    add_heading(doc, "Defensibility", 2)
    for item in [
        "Workflow depth: finance, people, attendance, governance and giving live in one church-specific system.",
        "Trust network: relationships with pastors, treasurers, denominations and ministry organisations are difficult to replicate quickly.",
        "Permissioned financial history: verified records can reduce friction in partner underwriting without turning tithing into a consumer credit score.",
        "Distribution efficiency: denomination and church-network partnerships can reduce acquisition cost.",
        "Data portability and integrity: transparent records build confidence with churches, auditors and partners.",
    ]:
        add_bullet(doc, item, bullet_id)

    # 6 MoMo model.
    add_heading(doc, "6. MoMo-informed partner-bank strategy", 1)
    add_heading(doc, "What MTN MoMo demonstrates", 2)
    add_body(doc, "MTN MoMo did not remove the need for regulated financial institutions. It separated the customer-facing platform from the licensed custody and issuance of money. In South Africa, MTN's Mobile Fintech entity is an authorised juristic representative of African Bank, while banking services are provided by African Bank. The MoMo customer balance represents electronic money issued through the bank-backed structure. [S8] [S9]")
    add_body(doc, "MTN owns distribution, brand, technology, customer experience, merchant access and everyday use cases. Partners contribute licences, regulated balance sheets, specialist products, capital and payment access. MTN's own strategy describes the wallet as the core that supports payments, remittance, lending, insurance and commerce through a partner ecosystem. [S10]")

    add_heading(doc, "The Churpay equivalent", 2)
    momo_rows = [
        ("Customer relationship", "MTN MoMo", "Churpay"),
        ("Primary distribution", "Mobile subscribers and agents", "Churches, pastors, treasurers and denominations"),
        ("Core interface", "MoMo wallet/app/USSD", "Churpay app, church portal and financial operating system"),
        ("Funds held by", "Licensed partner bank", "Licensed partner bank"),
        ("Regulated add-ons", "Loans, insurance, remittance partners", "Credit, insurance, savings and remittance partners"),
        ("Data advantage", "Everyday payment behaviour", "Church cash flow, governance and operational history"),
    ]
    add_table(doc, ["Layer", "MoMo", "Churpay"], momo_rows, [1.4, 2.3, 2.8], font_size=9.0)

    add_callout(doc, "Strategic implication", "Churpay does not need to hold deposits to own the church financial experience. It needs a bank-of-record partner, precise legal agreements, strong controls and a product churches prefer to conventional banking interfaces.")

    add_heading(doc, "Proposed partner-bank architecture", 2)
    architecture_rows = [
        ("Church", "Owns its funds, data permissions and authorised-signatory decisions."),
        ("Churpay", "Provides onboarding, interface, records, controls, support and programme orchestration."),
        ("Partner bank", "Holds deposits, issues accounts/cards where agreed, settles funds and performs regulated banking duties."),
        ("Payment provider", "Processes giving and merchant-payment flows and provides settlement metadata."),
        ("Credit provider", "Owns underwriting, affordability, agreements, funding and regulated credit conduct."),
        ("Insurer/FSP", "Provides insurance products, advice/intermediation and claims handling where applicable."),
    ]
    add_table(doc, ["Participant", "Responsibility"], architecture_rows, [1.35, 5.15], font_size=9.3)

    # 7 Product architecture.
    add_heading(doc, "7. Product architecture", 1)
    add_heading(doc, "Product family", 2)
    product_rows = [
        ("Churpay Core", "Giving, payments, records, projects, events and member history", "Live / expanding"),
        ("Churpay Growth", "Church operations, payroll, budgets, care, attendance and communications", "Live / expanding"),
        ("Financial Passport", "Verified identity, governance, records, statements and readiness pack", "Build next"),
        ("Church Account", "Partner-bank account, savings pockets, cards and treasury controls", "Partner phase"),
        ("Churpay Capital", "Partner-provided asset, solar, vehicle, renovation and working-capital finance", "Partner phase"),
        ("Churpay Protect", "Partner-provided insurance and risk protection", "Later"),
        ("Churpay Community", "Optional member savings, remittance and financial education", "Later"),
    ]
    add_table(doc, ["Product", "Purpose", "Status"], product_rows, [1.4, 4.05, 1.05], font_size=9.0)

    add_heading(doc, "Flagship bridge product: Church Financial Passport", 2)
    add_body(doc, "The Financial Passport is the bridge between today's operating system and tomorrow's financial ecosystem. It should organise evidence, not make or promise a credit decision.")
    passport_items = [
        "Verified church legal identity, address, leadership and authorised signatories.",
        "Governance documents, resolutions, policies and audit history.",
        "Giving, payment and cash-flow history with reconciliation status.",
        "Budgets, expenses, liabilities and existing finance commitments.",
        "Project purpose, quotations, milestones and repayment sources.",
        "Consent controls defining what information may be shared with which partner.",
        "Readiness indicators with transparent explanations and correction workflows.",
    ]
    for item in passport_items:
        add_bullet(doc, item, bullet_id)
    add_callout(doc, "Boundary", "The Passport must never be marketed as an official credit score. A bank or registered credit provider remains responsible for underwriting and approval.")

    # 8 Roadmap.
    add_heading(doc, "8. 2026-2030 roadmap", 1)
    add_heading(doc, "Phased execution plan", 2)
    roadmap_rows = [
        ("1. Foundation", "Now-Dec 2026", "Reliable church records, reconciliation, governance, security baseline and product activation", "12 months of clean cohort data; >99.5% ledger-to-provider reconciliation; verified onboarding"),
        ("2. Readiness", "2027 H1", "Financial Passport alpha, consent centre, partner data room and bank RFP", "Pilot with 20-50 churches; legal review; partner term sheet"),
        ("3. Partner account", "2027 H2-2028", "Churpay Church Account, cards, savings pockets and treasury controls", "Licensed bank of record; approved operating model; controlled launch"),
        ("4. Capital", "2028-2029", "Partner-funded equipment, solar, vehicle, renovation and working-capital products", "Responsible underwriting; portfolio reporting; acceptable arrears and complaints"),
        ("5. Community", "2029-2030", "Optional staff/member savings, protection, remittance and education", "Explicit consent; church cannot access personal financial data; licensed providers"),
        ("6. Licence decision", "2030+", "Choose partner-led permanence, mutual/co-operative route or commercial bank", "Capital, governance, risk team, regulator readiness and board approval"),
    ]
    add_table(doc, ["Phase", "Timing", "Build", "Exit gate"], roadmap_rows, [1.05, 1.05, 2.15, 2.25], font_size=8.25)

    add_heading(doc, "Phase gates are mandatory", 2)
    for item in [
        "No partner account before bank-of-record contracts, operating responsibilities and complaint ownership are clear.",
        "No credit launch before the provider, affordability method, arrears process and customer communications are approved.",
        "No member products before strict separation of church and personal data is technically enforced.",
        "No banking-licence application before an independent board confirms capital, management and risk capability.",
    ]:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Recommended 2026 product priorities", 2)
    priorities = [
        ("P0", "Payments and reconciliation reliability", "Protect trust and produce accurate financial history."),
        ("P0", "Church KYB and signatory verification", "Create a partner-ready identity layer."),
        ("P0", "Audit trail and permissions", "Strengthen governance and bank-partner confidence."),
        ("P1", "Statement import and financial health dashboard", "Reduce manual finance work and prepare Passport inputs."),
        ("P1", "Financial Passport alpha", "Test whether partner institutions find the evidence useful."),
        ("P2", "Bank-account interface prototype", "Validate demand without representing it as a live bank product."),
    ]
    add_table(doc, ["Priority", "Capability", "Reason"], priorities, [0.7, 2.5, 3.3], font_size=9.1)

    # 9 Regulatory.
    add_heading(doc, "9. Regulatory and licensing strategy", 1)
    add_heading(doc, "Regulatory position today", 2)
    add_body(doc, "Churpay should preserve its non-custodial position while building the foundation. In South Africa, soliciting or advertising for deposits and accepting repayable money from the public is banking business. An entity may not conduct that business without registration by the Prudential Authority. [S1]")
    add_body(doc, "The South African Reserve Bank is responsible for the National Payment System. Payment participation, clearing, settlement, system operation and third-party payment activity require the relevant authorisation, designation, registration or bank sponsorship. The regulatory model is evolving toward broader activity-based participation for non-banks, so Churpay should monitor the Payments Ecosystem Modernisation programme. [S2]")

    add_heading(doc, "Licence and structure options", 2)
    licence_rows = [
        ("Partner-bank programme", "Licensed bank holds deposits; Churpay provides interface and programme services", "Fastest; lowest balance-sheet risk", "Recommended now"),
        ("Mutual bank", "Depositor-members participate in ownership/control", "Mission alignment; R10m statutory minimum capital", "Evaluate after scale"),
        ("Co-operative bank", "Member/common-bond institution under co-operative framework", "Community ownership; narrower structure", "Evaluate with counsel"),
        ("Commercial bank", "Public company registered under the Banks Act", "Maximum control and scalability; R250m statutory minimum capital", "Long-term option"),
    ]
    add_table(doc, ["Route", "Model", "Implication", "Position"], licence_rows, [1.25, 2.3, 2.0, 0.95], font_size=8.45)
    add_small(doc, "The Prudential Authority states minimum capital of R10m for a mutual bank and R250m for a commercial bank. Actual capital, systems, governance and operating costs would be materially higher. [S1]")

    add_heading(doc, "Regulatory workstreams", 2)
    regulatory_rows = [
        ("Banking", "Prudential Authority", "Deposits, bank licensing, governance, prudential requirements"),
        ("Conduct", "FSCA", "Financial products, advice/intermediation and fair customer outcomes"),
        ("Payments", "SARB National Payment System Department", "Payment activities, system participation and settlement"),
        ("Financial crime", "FIC and relevant supervisors", "Registration, customer due diligence, sanctions, monitoring, reporting and RMCP"),
        ("Credit", "National Credit Regulator", "Registered credit-provider structures and responsible credit conduct"),
        ("Privacy", "Information Regulator", "POPIA lawful processing, security safeguards, breach reporting and data-subject rights"),
    ]
    add_table(doc, ["Workstream", "Authority", "Churpay concern"], regulatory_rows, [1.1, 1.65, 3.75], font_size=9.0)

    add_heading(doc, "Immediate regulatory actions", 2)
    actions = [
        "Appoint South African financial-regulatory counsel and a senior compliance adviser.",
        "Submit a focused enquiry to the IFWG Regulatory Guidance Unit covering the Financial Passport and proposed partner-bank role.",
        "Apply to the IFWG Regulatory Sandbox only when a specific product and controlled test are ready; sandbox participation does not replace licensing. [S7]",
        "Create a responsibility matrix for Churpay, Paystack, the bank of record, credit provider, insurer and customer-support teams.",
        "Conduct a marketing-language review before using bank, account, deposit, savings, credit or investment claims.",
    ]
    for item in actions:
        add_number(doc, item, number_id)

    add_heading(doc, "Public-language guardrails", 2)
    language_rows = [
        ("Use now", "Building Africa's Christian financial home; Tomorrow's Bank as a clearly qualified long-term vision."),
        ("Use with partner", "Churpay Church Account - banking services provided by [licensed bank]."),
        ("Do not use yet", "Deposit with Churpay; Churpay bank account; Churpay will approve your loan; guaranteed finance."),
        ("Required qualifier", "Future regulated financial services would be subject to applicable licences and partnerships."),
    ]
    add_table(doc, ["Category", "Wording"], language_rows, [1.35, 5.15], font_size=9.3)

    # 10 GTM.
    add_heading(doc, "10. Go-to-market plan", 1)
    add_heading(doc, "Distribution strategy", 2)
    add_body(doc, "Churpay's advantage should be a trusted church distribution network, not expensive broad-market advertising. The sales model combines direct onboarding, denomination partnerships, pastor advocacy and proof-driven content.")
    channels = [
        ("Founder-led sales", "Top churches, denominations and early bank-partner reference customers", "Trust and learning"),
        ("Denomination partnerships", "Group agreements, regional rollouts and shared onboarding", "Lower CAC and scale"),
        ("Pastor ambassador programme", "Credible leaders demonstrate workflows and results", "Peer trust"),
        ("Finance-team workshops", "Treasurer training, governance and readiness sessions", "Activation and retention"),
        ("Digital content", "Tomorrow's Bank vision, product education, case studies and demos", "Demand generation"),
        ("Referral loops", "Church-to-church and member-to-church recommendations", "Efficient expansion"),
    ]
    add_table(doc, ["Channel", "Method", "Primary job"], channels, [1.45, 3.8, 1.25], font_size=9.1)

    add_heading(doc, "Ideal activation journey", 2)
    journey = [
        "Church leader sees the vision or receives a trusted referral.",
        "A 30-minute discovery call identifies giving, finance and operating needs.",
        "The church completes identity, signatory and bank verification.",
        "Churpay configures funds, QR links, permissions and records.",
        "A Sunday giving launch creates the first real transaction and receipt flow.",
        "The finance team completes reconciliation and imports historic records.",
        "Within 60 days the church adopts at least one deeper workflow: recurring giving, budgets, payroll, attendance or communications.",
        "After sufficient history, the church may opt into the Financial Passport pilot.",
    ]
    for item in journey:
        add_number(doc, item, activation_number_id)

    add_heading(doc, "Funnel targets", 2)
    funnel_rows = [
        ("Qualified lead to demo", "25%+"),
        ("Demo to trial/onboarding", "40%+"),
        ("Onboarding to payment activation", "70% within 60 days"),
        ("Trial to paid plan where eligible", "60%+"),
        ("90-day active retention", "80%+"),
        ("12-month church retention", "90%+"),
        ("Referral-sourced new churches", "30%+ by Year 2"),
    ]
    add_table(doc, ["Funnel metric", "Target"], funnel_rows, [4.9, 1.6], font_size=9.4, alignments=[WD_ALIGN_PARAGRAPH.LEFT, WD_ALIGN_PARAGRAPH.CENTER])

    # 11 Operating and technology.
    add_heading(doc, "11. Operating and technology model", 1)
    add_heading(doc, "Organisation by stage", 2)
    team_rows = [
        ("Year 1", "8-10", "Product/engineering, founder sales, onboarding, customer success, finance/compliance lead"),
        ("Year 2", "15-20", "Add partnership, risk, security, data, regional onboarding and support"),
        ("Year 3", "25-35", "Add regulated-product operations, credit oversight, treasury liaison and QA"),
        ("Years 4-5", "45-75", "Scale sales, support, risk, audit, data, platform reliability and partner operations"),
    ]
    add_table(doc, ["Stage", "Team size", "Critical capabilities"], team_rows, [1.0, 0.9, 4.6], font_size=9.1)

    add_heading(doc, "Leadership capabilities required", 2)
    for item in [
        "Chief executive with church credibility and partnership discipline.",
        "Chief product/technology leadership with secure financial-platform experience.",
        "Chief risk/compliance leadership before regulated product expansion.",
        "Banking partnerships executive able to negotiate bank-of-record and programme agreements.",
        "Finance leader responsible for runway, unit economics, audit readiness and funding.",
        "Independent directors with banking, risk, cybersecurity, church governance and consumer-conduct expertise.",
    ]:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Technology and control priorities", 2)
    tech_rows = [
        ("Identity", "Church KYB, signatories, beneficial ownership, role-based access and re-verification"),
        ("Ledger integrity", "Immutable references, double-entry principles where appropriate, reconciliation and exception queues"),
        ("Security", "MFA, encryption, secrets management, vulnerability management, incident response and independent testing"),
        ("Privacy", "Purpose limitation, consent, data minimisation, retention rules, access requests and breach workflows"),
        ("Partner operations", "API monitoring, settlement visibility, retries, disputes, complaints and service-level reporting"),
        ("Resilience", "Backups, tested recovery, observability, capacity planning and vendor exit plans"),
    ]
    add_table(doc, ["Domain", "Minimum capability"], tech_rows, [1.25, 5.25], font_size=9.2)
    add_small(doc, "POPIA requires reasonable technical and organisational safeguards, risk identification, ongoing verification and security-compromise notification. [S11]")

    # 12 Financial plan.
    add_heading(doc, "12. Financial plan and funding", 1)
    add_heading(doc, "Illustrative base case", 2)
    financial_rows = [
        ("Y1", "300", "R7,500", "R2.25m", "58%", "(R4.70m)"),
        ("Y2", "900", "R8,000", "R7.20m", "64%", "(R5.40m)"),
        ("Y3", "2,200", "R8,500", "R18.70m", "69%", "(R5.10m)"),
        ("Y4", "5,000", "R9,500", "R47.50m", "72%", "R2.20m"),
        ("Y5", "10,000", "R11,000", "R110.00m", "74%", "R26.40m"),
    ]
    add_table(doc, ["Year", "Active churches", "Revenue/church", "Revenue", "Gross margin", "EBITDA"], financial_rows, [0.55, 1.05, 1.25, 1.0, 1.15, 1.0], font_size=8.65, alignments=[WD_ALIGN_PARAGRAPH.CENTER]*6)
    add_small(doc, "Management planning case only. Revenue includes subscriptions and platform economics, with partner-product revenue becoming material from Year 3. It excludes bank-licence capital, taxes and unapproved interest-margin assumptions.")
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.add_run().add_picture(str(chart_path), width=Inches(6.25))
    set_last_picture_alt(doc, "Illustrative financial plan chart", "A chart showing illustrative Churpay revenue growth from R2.25 million to R110 million and EBITDA moving from negative to positive by Year 4.")
    add_small(doc, "Figure 1. Illustrative base-case path. EBITDA turns positive in Year 4 under the stated assumptions.", italic=True)

    add_heading(doc, "Core assumptions", 2)
    assumptions = [
        "Active churches grow from 300 in Year 1 to 10,000 in Year 5.",
        "Blended annual revenue per church grows as payment activity, paid-plan penetration and partner products deepen.",
        "Gross margin improves through automation, partner scale and support productivity.",
        "The company invests ahead of revenue in security, risk, customer success and partner integrations.",
        "Credit losses remain with licensed funding partners unless a later approved structure changes this.",
        "No commercial or mutual bank licence is funded inside this operating model.",
    ]
    for item in assumptions:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Scenario view", 2)
    scenario_rows = [
        ("Downside", "5,000", "R45m", "Y5 or later", "Slow partnerships, lower payment activation and heavier support cost"),
        ("Base", "10,000", "R110m", "Y4", "Denomination distribution, strong retention and partner products from Y3"),
        ("Upside", "18,000", "R225m", "Y3-Y4", "National partnerships, high activation and rapid account adoption"),
    ]
    add_table(doc, ["Scenario", "Y5 churches", "Y5 revenue", "Break-even", "Primary condition"], scenario_rows, [0.85, 1.0, 1.0, 0.9, 2.75], font_size=8.8)

    add_heading(doc, "Funding plan", 2)
    funding_rows = [
        ("Foundation round", "R5m-R8m", "12-18 months", "Core product reliability, onboarding, customer success, regulatory counsel and security"),
        ("Partner-readiness round", "R12m-R20m", "18-24 months", "Bank integration, risk/compliance team, Passport pilots and scaled distribution"),
        ("Regulated-product expansion", "R8m-R15m", "As milestones justify", "Account programme operations, partner credit, data and service controls"),
    ]
    add_table(doc, ["Stage", "Planning range", "Runway", "Use"], funding_rows, [1.35, 1.05, 1.0, 3.1], font_size=8.8)
    add_callout(doc, "Capital boundary", "The operating funding plan is separate from licence capital. A mutual bank has a R10m statutory minimum and a commercial bank R250m, but real establishment capital and operating resources would be significantly higher. [S1]")

    # 13 Governance and risk.
    add_heading(doc, "13. Governance, ethics and risk", 1)
    add_heading(doc, "Non-negotiable ethical rules", 2)
    ethical = [
        "A pastor must never be able to see a member's personal financial account, credit or insurance information.",
        "Giving history must not be used to determine an individual's creditworthiness.",
        "Faith, pastoral authority or prosperity claims must never be used to pressure product adoption or repayment.",
        "Church lending decisions must be based on affordability, governance and responsible underwriting.",
        "Church deposits must remain legally and operationally separate from Churpay's corporate funds.",
        "Product fees, partner identities, complaints routes and risks must be clear before acceptance.",
        "An independent credit or product committee must oversee high-risk financial products.",
    ]
    for item in ethical:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Principal risk register", 2)
    risk_rows = [
        ("Regulatory misclassification", "High", "High", "Formal legal opinions, regulator engagement, partner contracts and marketing review"),
        ("Payments/reconciliation failure", "Medium", "High", "Automated reconciliation, exception queues, monitoring and tested recovery"),
        ("Security or privacy breach", "Medium", "Severe", "MFA, encryption, least privilege, independent tests and incident response"),
        ("Pastoral misuse of member data", "Low-Med", "Severe", "Hard technical separation, audit logs, policy, training and sanctions"),
        ("Poor partner conduct", "Medium", "High", "Due diligence, SLAs, complaints ownership, audit rights and exit plan"),
        ("Credit harm/reputational loss", "Medium", "High", "Partner underwriting, affordability, transparent terms and hardship process"),
        ("Concentration in one provider", "Medium", "High", "Portability, secondary-provider planning and contractual transition rights"),
        ("Slow church activation", "High", "Medium", "Hands-on onboarding, Sunday launch playbook, treasurer training and cohort analysis"),
        ("Capital shortfall", "Medium", "High", "Milestone funding, runway gates, cost discipline and no premature licence pursuit"),
    ]
    add_table(doc, ["Risk", "Likelihood", "Impact", "Primary control"], risk_rows, [1.6, 0.8, 0.7, 3.4], font_size=8.35)

    add_heading(doc, "Board and committee structure", 2)
    board_rows = [
        ("Board", "Strategy, capital, risk appetite, regulated-product approval and executive accountability"),
        ("Risk and audit committee", "Financial controls, security, compliance, incidents, partner risk and internal audit"),
        ("Product and ethics committee", "Customer outcomes, church/member boundaries, consent, complaints and vulnerable customers"),
        ("Partner credit committee", "Portfolio standards, affordability, exceptions, arrears and fair treatment"),
        ("Pastoral advisory council", "Needs insight and trust feedback; no access to customer financial decisions or private data"),
    ]
    add_table(doc, ["Body", "Mandate"], board_rows, [1.7, 4.8], font_size=9.2)

    # 14 scorecard.
    add_heading(doc, "14. Performance scorecard", 1)
    add_heading(doc, "Board-level metrics", 2)
    kpi_rows = [
        ("Growth", "Verified active churches", "Monthly", "Church completes meaningful workflow in previous 30 days"),
        ("Activation", "Payment-active within 60 days", "Monthly", ">=70%"),
        ("Retention", "12-month church retention", "Quarterly", ">=90%"),
        ("Revenue", "Blended monthly revenue per church", "Monthly", "Track against annual plan"),
        ("Payments", "Ledger-to-provider reconciliation", "Daily", ">=99.5%; all exceptions aged"),
        ("Support", "Time to first response / resolution", "Weekly", "Tier-specific service target"),
        ("Trust", "Complaints and upheld complaints", "Monthly", "Downward trend; root-cause closure"),
        ("Security", "Critical incidents and remediation age", "Monthly", "Zero unresolved critical findings"),
        ("Readiness", "Passport-complete pilot churches", "Monthly", "Evidence completeness and partner usefulness"),
        ("Partnerships", "Signed/active regulated partners", "Quarterly", "Milestone-based, not vanity count"),
    ]
    add_table(doc, ["Area", "Metric", "Cadence", "Standard"], kpi_rows, [0.9, 2.3, 0.9, 2.4], font_size=8.6)

    add_heading(doc, "Product launch gates", 2)
    gate_rows = [
        ("Financial Passport", "Legal basis, customer consent, correction workflow, partner utility test and no automated adverse decision"),
        ("Partner account", "Bank contract, safeguarding/custody clarity, complaints ownership, reconciliation and controlled pilot"),
        ("Partner credit", "Registered provider, approved affordability, transparent terms, arrears process and portfolio reporting"),
        ("Member products", "Personal/church data separation, opt-in consent, independent support and no pastoral visibility"),
        ("Licence application", "Capital plan, experienced executives, independent board, risk systems and regulator pre-engagement"),
    ]
    add_table(doc, ["Launch", "Minimum gate"], gate_rows, [1.4, 5.1], font_size=9.1)

    # 15 first 90 days.
    add_heading(doc, "15. First 90 days", 1)
    add_heading(doc, "Execution programme", 2)
    days_rows = [
        ("Days 1-30", "Strategy and governance", "Approve this roadmap, appoint regulatory counsel, name executive owners and establish board risk cadence", "CEO / Board"),
        ("Days 1-30", "Customer discovery", "Interview 30 churches across size, denomination and region; document account, credit and governance needs", "Growth / Product"),
        ("Days 1-45", "Regulatory mapping", "Prepare IFWG Regulatory Guidance Unit enquiry and a role-by-role regulatory responsibility matrix", "Legal / Risk"),
        ("Days 15-60", "Financial Passport", "Define data schema, consent model, correction rights, partner-facing report and 20-church pilot", "Product / Data"),
        ("Days 15-60", "Bank partner RFP", "Create proposition, volume model, product scope, integration needs, risk controls and commercial options", "Partnerships / Finance"),
        ("Days 30-75", "Control baseline", "Complete access, ledger, reconciliation, incident, backup, privacy and vendor-risk assessment", "Technology / Risk"),
        ("Days 45-90", "Distribution pilot", "Recruit pastor advisory group and run two regional finance-readiness workshops", "Growth / Customer Success"),
        ("Days 60-90", "Funding readiness", "Prepare audited assumptions, cohort dashboard, data room and milestone-based funding narrative", "CEO / Finance"),
        ("Day 90", "Board gate", "Approve or stop Passport pilot, bank RFP and next-stage hiring based on evidence", "Board"),
    ]
    add_table(doc, ["Window", "Workstream", "Deliverable", "Owner"], days_rows, [1.0, 1.25, 3.3, 0.95], font_size=8.35)

    add_heading(doc, "Day-90 evidence pack", 2)
    evidence = [
        "Thirty structured church interviews and an evidence-based product-needs summary.",
        "Twenty signed pilot expressions of interest for the Financial Passport.",
        "A complete regulatory issue list and formal counsel position on the proposed model.",
        "A bank-partner RFP sent to a shortlist of credible institutions.",
        "A live board dashboard for activation, retention, reconciliation, complaints and runway.",
        "A security and privacy remediation plan with owners and dates.",
        "A revised five-year model built from observed conversion, payment and support data.",
    ]
    for item in evidence:
        add_bullet(doc, item, bullet_id)

    # 16 Decisions required.
    add_heading(doc, "16. Decisions required", 1)
    add_heading(doc, "Leadership decisions", 2)
    decisions = [
        ("D1", "Approve partner-first banking strategy", "Do not pursue direct deposit-taking in the current phase."),
        ("D2", "Approve the Financial Passport as the bridge product", "Build evidence and consent before finance facilitation."),
        ("D3", "Approve regulatory and risk hiring", "Add senior capability before bank and credit products."),
        ("D4", "Approve public-language rules", "Keep Tomorrow's Bank aspirational and qualified."),
        ("D5", "Approve bank-partner RFP", "Seek a partner able to hold funds, support accounts/cards and scale with Churpay."),
        ("D6", "Approve milestone funding plan", "Release investment against product, partner, control and activation gates."),
        ("D7", "Defer banking-licence choice", "Revisit only after scale, capital and regulator evidence exist."),
    ]
    add_table(doc, ["ID", "Decision", "Recommended position"], decisions, [0.55, 2.55, 3.4], font_size=9.1)
    add_callout(doc, "One-sentence strategy", "Churpay will build the trusted financial operating system and distribution network for African churches, deliver regulated products through licensed partners, and earn the right to consider its own banking licence later.")

    add_heading(doc, "What success looks like by the end of 2027", 2)
    success_2027 = [
        "A repeatable church acquisition and activation engine with strong retention.",
        "Reliable, audited financial and operational records across a meaningful church cohort.",
        "A tested Financial Passport that churches and financial partners find useful.",
        "A signed bank-of-record or equivalent regulated partnership pathway.",
        "A board-approved risk, privacy, complaints and partner-governance framework.",
        "Enough evidence to decide whether Churpay should launch a partner-powered Church Account.",
    ]
    for item in success_2027:
        add_bullet(doc, item, bullet_id)

    # 17 Sources.
    add_heading(doc, "17. Sources and assumptions", 1)
    add_heading(doc, "Regulatory and market sources", 2)
    sources = [
        ("S1", "South African Reserve Bank, Prudential Authority licensing and functions", "https://www.resbank.co.za/en/home/what-we-do/Prudentialregulation/functions-of-the-prudential-authority"),
        ("S2", "South African Reserve Bank, Payments and Settlements / Payments Ecosystem Modernisation", "https://www.resbank.co.za/en/home/what-we-do/payments-and-settlements"),
        ("S3", "Financial Intelligence Centre, compliance obligations", "https://www.fic.gov.za/Compliance/"),
        ("S4", "Financial Sector Conduct Authority, regulated entities", "https://www.fsca.co.za/Regulated-Entities/"),
        ("S5", "National Credit Regulator, register of registrants", "https://www.ncr.org.za/register/"),
        ("S6", "South African Reserve Bank, Corporation for Deposit Insurance FAQs", "https://www.resbank.co.za/en/home/what-we-do/Deposit-insurance/CODI-Frequently-Asked-Questions"),
        ("S7", "Intergovernmental Fintech Working Group, Regulatory Sandbox", "https://www.ifwg.co.za/Pages/IFWG_Regulatory_Sandbox.aspx"),
        ("S8", "MTN MoMo South Africa Collection Service Agreement", "https://momodeveloper.mtn.com/SouthAfrica_Collection_productDetails"),
        ("S9", "MTN Mobile Fintech PAIA manual and African Bank disclosure", "https://onlinecms.mtn.co.za/sites/default/files/final-paia-manual-september-2024.pdf"),
        ("S10", "MTN Group FY2024 Integrated Report", "https://www.mtn.com/wp-content/uploads/2025/06/MTN-Group-FY-24-Integrated-Report_Interactive_98465f.pdf"),
        ("S11", "Information Regulator South Africa, POPIA guidance", "https://inforegulator.org.za/popia/"),
        ("S12", "Churpay public platform statistics endpoint, accessed 22 July 2026", "https://api.churpay.com/api/public/platform-stats"),
        ("S13", "Churpay public website and pricing, accessed 22 July 2026", "https://churpay.com/"),
    ]
    for source_id, title, url in sources:
        add_source_line(doc, source_id, title, url)

    add_heading(doc, "Planning assumptions requiring validation", 2)
    assumptions_validate = [
        "Addressable church universe and segment sizes.",
        "Conversion rates, payment activation and paid-plan penetration.",
        "Average processed giving volume by church size.",
        "Support cost per active church and onboarding capacity.",
        "Bank-partner economics, minimum volumes and integration cost.",
        "Credit demand, affordability, default risk and regulated partner appetite.",
        "Funding availability and the timing of regulated-product revenue.",
    ]
    for item in assumptions_validate:
        add_bullet(doc, item, bullet_id)

    add_heading(doc, "Important notice", 2)
    add_body(doc, "This document is a strategic working plan. It does not constitute legal, regulatory, investment, accounting or credit advice. Churpay must obtain formal advice and required approvals before offering or advertising regulated financial services.", italic=True, color=GRAY)

    closing_image = doc.add_picture(str(cover_path), width=Inches(6.5))
    closing_image.alignment = WD_ALIGN_PARAGRAPH.CENTER
    set_last_picture_alt(
        doc,
        "Churpay vision",
        "Church leaders reviewing financial information together in a church setting.",
    )
    closing = doc.add_paragraph()
    closing.alignment = WD_ALIGN_PARAGRAPH.CENTER
    set_para_format(closing, before=7, after=0, line=1.0)
    r = closing.add_run("Tomorrow's Bank begins with today's stewardship.")
    set_run_font(r, size=12, color=TEAL_DARK, bold=True)

    # Document metadata.
    props = doc.core_properties
    props.title = "Churpay Strategic Business Plan and Roadmap 2026-2030"
    props.subject = "Partner-first pathway to Africa's Christian financial home"
    props.author = "Churpay"
    props.keywords = "Churpay, strategy, business plan, roadmap, church finance, partner bank"
    props.comments = "Confidential working document prepared 22 July 2026"

    doc.save(OUT_PATH)
    return OUT_PATH


if __name__ == "__main__":
    print(build_document())
