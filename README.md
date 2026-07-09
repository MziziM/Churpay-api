# ChurPay Hardware Design Bible v1.0

Project Oasis is the ChurPay hardware ecosystem for church giving. It extends ChurPay from mobile and web workflows into trusted physical collection points for services, foyers, children, events, and finance teams.

Version: 1.0  
Status: Concept and MVP engineering documentation  
Last updated: 2026-06-28  
Owner: ChurPay  

## Product Family

1. oBasket Lite - portable smart offering basket for ushers
2. oBasket Pro - premium portable version
3. oStand - foyer self-service giving kiosk
4. oBox - wall-mounted giving terminal
5. oMini - children's giving station
6. oDock - charging and storage dock
7. oCarry - protective carry case

## Brand System

Primary colors:

- Matte black
- Teal
- White

Design intent: physical devices should feel secure, calm, church-appropriate, and easy to trust. The product must not look like a nightclub device, consumer toy, or generic payment terminal. It should look like a ChurPay object.

## Folder Structure

```text
.
+-- README.md
+-- scripts
|   +-- build_hardware_bible_export.mjs
+-- exports
|   +-- README.md
+-- assets
|   +-- diagrams
|   |   +-- churpay_sync_flow.mmd
|   |   +-- device_flow.mmd
|   |   +-- hardware_architecture.mmd
|   +-- product_renders
|       +-- obasket_lite_annotated.svg
|       +-- obasket_master_pack_board.svg
|       +-- obasket_master_pack_cover.svg
|       +-- product_family_placeholder.svg
+-- api
|   +-- device_api_spec.md
+-- bom
|   +-- obasket_lite_bom.csv
|   +-- ostand_bom.csv
+-- diagrams
|   +-- wiring_notes.md
+-- docs
    +-- project_oasis
    |   +-- 01_cover.md
    |   +-- 02_executive_summary.md
    |   +-- 03_product_family.md
    |   +-- 04_industrial_design.md
    |   +-- 05_engineering.md
    |   +-- 06_pcb.md
    |   +-- 07_electronics.md
    |   +-- 08_manufacturing.md
    |   +-- 09_assembly.md
    |   +-- 10_packaging.md
    |   +-- 11_factory_requirements.md
    |   +-- 12_bom.md
    |   +-- 13_cost_analysis.md
    |   +-- 14_quality_control.md
    |   +-- 15_shipping.md
    |   +-- 16_warranty.md
    |   +-- 17_churpay_software.md
    |   +-- 18_investor_deck.md
    +-- 00_documentation_site.md
    +-- 01_brand_dna.md
    +-- 02_product_family.md
    +-- 03_obasket_lite.md
    +-- 04_ostand.md
    +-- 05_obox.md
    +-- 06_omini.md
    +-- 07_electronics.md
    +-- 08_mechanical_design.md
    +-- 09_manufacturing.md
    +-- 10_software_integration.md
    +-- 11_costing.md
    +-- 12_suppliers.md
    +-- 13_investor_summary.md
    +-- 14_manufacturer_rfq.md
    +-- 15_investor_one_page.md
    +-- 16_church_sales_brochure.md
```

## How To Use This Bible

- For the organized hardware program workspace, open `Project-Oasis/`.
- Manufacturers should start with `docs/08_mechanical_design.md`, `docs/09_manufacturing.md`, and the BOM files.
- Electronics engineers should start with `docs/07_electronics.md`, `diagrams/wiring_notes.md`, and `api/device_api_spec.md`.
- ChurPay software engineers should start with `docs/10_software_integration.md`.
- Investors and partners should start with `docs/02_product_family.md`, `docs/11_costing.md`, and `docs/13_investor_summary.md`.
- Manufacturers requesting quotes should use `docs/14_manufacturer_rfq.md`.
- Church-facing sales conversations should use `docs/16_church_sales_brochure.md`.

## PDF-Ready Export

Run:

```bash
node scripts/build_hardware_bible_export.mjs
```

The script combines the 18-section Project Oasis pack into:

- `exports/project_oasis_hardware_design_bible_v1_pdf_ready.md`
- `exports/project_oasis_hardware_design_bible_v1_pdf_ready.html`

The Markdown export includes Mermaid source blocks. The HTML export includes print CSS and Mermaid rendering through a browser module import.

## Visual Boards

The PDF-ready pack includes product-board style visuals inspired by the oBasket master-pack reference:

- `assets/product_renders/obasket_master_pack_cover.svg`
- `assets/product_renders/obasket_master_pack_board.svg`
- `assets/product_renders/obasket_lite_annotated.svg`

## Diagrams

Mermaid source diagrams live in `assets/diagrams/`:

- `device_flow.mmd`
- `churpay_sync_flow.mmd`
- `hardware_architecture.mmd`

These are included automatically in the combined export.

## MVP Priority

The recommended first build is oBasket Lite because it proves the most important Project Oasis idea: keep the familiar offering moment while connecting the collection to ChurPay records.

MVP order:

1. oBasket Lite alpha prototype with QR, member lookup, cash session tracking, tamper logging, battery monitoring, and offline sync.
2. oStand foyer kiosk using more available kiosk hardware patterns.
3. oBox wall terminal for fixed placement.
4. oMini for children's ministry giving education and parent-approved giving.
5. oDock and oCarry for fleet operations.
6. oBasket Pro after Lite ergonomics and church workflow are validated.

## Important Unknowns

These are deliberately marked as TBD until engineering validation:

- Final payment certification path
- Final card/NFC provider integration
- Final coin and note validator models
- Final battery certification and transport requirements
- Final enclosure wall thickness and tooling approach
- Final exact weights after component selection
- Final retail pricing after supplier quotes
- Final manufacturing partner

No fake certifications are claimed in this document set.
