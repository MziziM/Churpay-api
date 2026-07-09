# Project Oasis

Project Oasis is the ChurPay hardware program for connected church giving.

## Folder Structure

```text
Project-Oasis/
+-- Design/
+-- CAD/
+-- Electronics/
+-- Firmware/
+-- Manufacturing/
+-- Documentation/
+-- Marketing/
+-- Website/
+-- Investor/
```

## Product Family

- oBasket Lite - portable smart offering basket for ushers
- oBasket Pro - premium portable version
- oStand - foyer self-service giving kiosk
- oBox - wall-mounted giving terminal
- oMini - children's giving station
- oDock - charging and storage dock
- oCarry - protective carry case

## Recommended First Build

Start with oBasket Lite. It proves the core Project Oasis idea: preserve the familiar church offering moment while connecting cash, QR, NFC/member lookup, offline sync, tamper logging, battery monitoring, and reconciliation into ChurPay.

## How To Use This Workspace

- `Design/` - brand DNA, product family, industrial design, render placeholders
- `CAD/` - CAD deliverables, modelling brief, mechanical handoff requirements
- `Electronics/` - engineering, PCB, electronics, wiring notes, Mermaid diagrams, BOMs
- `Firmware/` - ChurPay software/device API and firmware direction
- `Manufacturing/` - RFQ, manufacturing, assembly, packaging, factory, BOM, cost, QC, shipping, warranty, suppliers
- `Documentation/` - 18-section PDF-ready source and exports
- `Marketing/` - church brochure, one-page summary, product visuals
- `Website/` - local PDF-ready HTML documentation site
- `Investor/` - investor deck and summaries

## PDF-Ready Export

The latest combined export is in:

- `Documentation/Exports/project_oasis_hardware_design_bible_v1_pdf_ready.md`
- `Documentation/Exports/project_oasis_hardware_design_bible_v1_pdf_ready.html`

The root repo script that generated it is:

```bash
node scripts/build_hardware_bible_export.mjs
```

## Visual Boards

The packaged visual boards are in `Design/Renders/` and are embedded in the PDF-ready document and local website:

- `Design/Renders/obasket_master_pack_cover.svg`
- `Design/Renders/obasket_master_pack_board.svg`
- `Design/Renders/obasket_lite_annotated.svg`

## Unknowns

Certifications, final supplier choices, final note validator model, battery compliance, payment provider path, tooling, and final retail pricing are all TBD until verified.
