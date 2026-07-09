# 00 - PDF-Ready Documentation Site

Project Oasis by ChurPay  
Documentation package: Hardware Design Bible v1.0  
Audience: manufacturers, electronics engineers, ChurPay software engineers, investors, church buyers

## Purpose

This documentation site is the source package for Project Oasis hardware planning. It is designed to be readable as separate files and also exportable as one PDF-ready document.

## How To Navigate

| Audience | Start Here | Then Read |
|---|---|---|
| Manufacturer | `docs/14_manufacturer_rfq.md` | `docs/08_mechanical_design.md`, `docs/09_manufacturing.md`, BOM files |
| Electronics engineer | `docs/07_electronics.md` | `diagrams/wiring_notes.md`, `api/device_api_spec.md` |
| ChurPay software engineer | `docs/10_software_integration.md` | `api/device_api_spec.md`, Mermaid sync flow |
| Investor | `docs/15_investor_one_page.md` | `docs/13_investor_summary.md`, `docs/11_costing.md` |
| Church buyer | `docs/16_church_sales_brochure.md` | `docs/02_product_family.md`, `docs/03_obasket_lite.md` |

## Export Workflow

Run:

```bash
node scripts/build_hardware_bible_export.mjs
```

The script writes:

- `exports/project_oasis_hardware_design_bible_v1_pdf_ready.md`
- `exports/project_oasis_hardware_design_bible_v1_pdf_ready.html`

The Markdown export is the safest source for PDF conversion in tools that render Mermaid. The HTML export includes print CSS and is intended for browser print-to-PDF.

## Diagram Sources

Mermaid source diagrams live in `assets/diagrams/`:

- `assets/diagrams/device_flow.mmd`
- `assets/diagrams/churpay_sync_flow.mmd`
- `assets/diagrams/hardware_architecture.mmd`

These are included in the combined export as Mermaid blocks.

## Render Assets

Product render placeholders and briefs live in `assets/product_renders/`. Replace placeholder visuals with CAD renders, industrial design sketches, or production photography as the design matures.

## Version Control

Treat this documentation set as an engineering source of truth:

- Update `TBD` fields as decisions are made.
- Do not remove risk notes simply to make the project look cleaner.
- Keep supplier claims evidence-backed.
- Keep pricing marked as estimates until quotes are received.
