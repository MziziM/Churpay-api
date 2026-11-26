# Design QA — Churpay direction 02

Date: 10 September 2026

**Final result: passed** for the scoped frontend preview. This is a direction proposal, not production acceptance or a pixel-identical recreation of Callivio. The user's brief requires approval before extending the direction to other workflows.

## Source and evidence

Source: https://www.behance.net/gallery/225485473/Callivio-CRM-SaaS-UX-UI-Design

Source visual truth: `/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/direction-02/reference-comparison.png`; focused source detail: `/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/direction-02/reference-focus.png`. The source module is a 1400 × 2657 presentation image, captured in a 1280 × 720 browser viewport. The implementation is an unframed, interactive Churpay workspace at 1440 × 1000 CSS pixels, DPR 1. The source contains perspective framing and different content; no pixel-distance or exact-font match is claimed. Comparison was at the level requested in the brief: composition, restraint, UI density, hierarchy and detail quality. Brand, product data, navigation and semantics intentionally differ.

Implementation captures: `/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/direction-02/overview-desktop.png`, `transactions-desktop.png`, `detail-desktop.png`. Source and implementation screenshots were emitted together in the same comparison input, first at full composition level and then using a readable focused source panel alongside the overview. The source panel establishes slender numerical emphasis, restrained supporting labels and fine separators; the implementation applies these principles to Churpay's financial fields.

Additional viewports: 1280 × 900, 1024 × 900, 768 × 1024, 390 × 844. Each inspected page's document width matched its viewport. Use viewport captures: the browser's full-page image stitch produced a scale artifact and was excluded from final evidence.

## Findings and iteration history

- **P2, resolved — small supporting labels.** Initial implementation text was too small. Increased small desktop text and darkened secondary labels/status text; reviewed the resulting desktop table, overview and drawer.
- **P2, resolved — mobile amount visibility.** The first phone table required sideways scrolling to see amounts. Replaced phone rows with a compact layout showing giver, amount and status together. Full fund, method, date and fee details remain in the drawer. Post-fix evidence: `transactions-mobile.png`; the amount bounding box ends at x=360 within the 390px viewport.
- **P2, resolved — date input synchronization.** Filling native date controls did not update results reliably in the in-app browser. Added explicit input handling; payment method Cash plus 10 September start/end returned exactly CP-2609-1848, one record.
- **P2, resolved — selection and sort context.** Clear selection and return to page one when filters change; sorting also returns to page one. Verified selection clearing on fund change, and amount sorting from page two returning to page one.
- **P3, resolved — attention count.** Count now includes all three visible exception groups, matching the displayed items.

No remaining actionable P0/P1/P2 finding was observed within this preview scope.

## Required visual surfaces

- **Typography:** bundled Inter regular/medium/semibold, moderately sized numbers, compact headings and consistent supporting labels. Inter is an intentional proposed workspace choice; the exact Callivio font was not identified. Existing Churpay logo retained.
- **Spacing:** consistent shell, aligned table controls and fine separators. Asymmetric overview collapses to a single column on tablet; phone transactions expose primary facts without horizontal scrolling.
- **Colors:** cool neutral surfaces, quiet teal actions and distinct text-labelled status colors. Reference blue/lime branding and presentation gradients were intentionally excluded per the brief. Formal WCAG contrast certification is outside this visual check.
- **Assets:** existing Churpay mark/wordmark and locally bundled fonts; initials for sample members. Reference presentation imagery and branding are not copied into the product. No decorative raster imagery is needed by these financial screens.
- **Content:** Churpay gift/gross/platform fee/provider fee/church-net fields, provider references and settlements; no invented CRM leads or sales pipeline. Sample environment is labelled. Payment success and settlement confirmation are distinguished.

## Behavior and validation

Verified in browser: overview/transactions navigation; search and empty-result recovery; status/fund filtering; exact-date/payment-method filtering; sorting and pagination; checkbox selection reset; transaction drawer; sample cash confirmation and audit event; related member and member transaction navigation; connection-error retry; mobile navigation and mobile detail access.

Vite production build passed: 33 modules, CSS 36.52 kB, JavaScript 179.60 kB (55.98 kB gzip). No Vite error overlay remained. A separate browser-console log capture was not completed; CSV download itself was not exercised in this final pass. Source export implementation generates sample rows only. No production API, migration, real payment or deployment was exercised.

## Handoff checklist

- [x] Shell, overview, transaction flow built in existing React/Vite stack.
- [x] Desktop, compact desktop, tablet and phone visual checks.
- [x] Core sample interactions and error recovery checked.
- [x] Preview production bundle builds.
- [x] Previous eight-screen concept preserved as direction 01.
- [ ] User approval of direction before extending remaining screens.

final result: passed
