# Churpay experience system

Implementation contract · 10 September 2026

Churpay uses calm working surfaces, recognizable typography, and one clear action per task. Giving must make the recipient and total unambiguous; staff workspaces must show outstanding work before analytics. Motion supports navigation and feedback; respect reduced-motion preferences.

## Sources and use

- Native theme: `brand/brand.js`, consumed through `src/components/ui/theme.js`.
- Web interaction tokens: `brand/experience.css`. Run `node scripts/sync-experience-tokens.mjs` after edits, then `node scripts/sync-experience-tokens.mjs --check` to verify both public mirrors.
- Marketing layout overrides: `churpay-web/src/experience.css`, loaded after the legacy stylesheet.
- Existing `tokens.css` and portal styles remain in use. These are incremental shared semantics; the legacy surfaces have not all been converted to one component library.

## Visual rules

| Purpose | Value / rule |
|---|---|
| Typeface | Figtree (variable, 300–900) for all interface text on web and native. Codec Pro remains only in the logo assets and as fallback. Decided 11 Sep 2026 with the illustrated member app. |
| Brand teal | `#09a895`, for brand marks and decoration |
| Primary action on light | `#087f73` with white text, approximately 4.9:1 |
| Primary action on native dark | `#098477` with white text, approximately 4.6:1 |
| Focus | Visible 3px outline with 3px offset on web |
| Native body / supporting text | 16 / 14 points; permit platform text scaling |
| Form controls | At least 44px high; web text inputs at least 16px |
| Mobile row actions | At least 44px; permit wrapping instead of clipping |
| Surfaces | Declare background and foreground together, especially for public giving |

Do not assume decorative brand teal is suitable behind small white text. Check actual computed colors, hover, focus, disabled, and error states. These values do not constitute a platform-wide accessibility certification.

## Interaction contracts

**Buttons:** provide an accessible name, expose disabled/busy state, and prevent duplicate submission. Explain the current stage accurately: checking a total is not charging a card.

**Forms:** keep the first useful field visible early on mobile; collect only what is needed at the current step. Errors belong next to the relevant input and in a visible announced summary. On wizard navigation, focus the new step heading. Preserve entered values after recoverable failures.

**Giving review:** before a payment write, show church, fund, gift, platform fee, total, frequency, and applicable payment method/date. Fetch the server quote again, reject a changed total, and provide an Edit action. Do not describe payment-provider fees as included in the platform fee.

**Pending payments:** keep the payment reference and recipient visible. Bound automatic polling, offer manual status checks and transaction history, and explain that leaving the screen does not cancel processing. Do not invite a duplicate payment after an uncertain result.

**Directories:** search and paginate on the server; show matched count and range. Exports must fetch every requested page and abort visibly if any page fails. Keep search state while inspecting a person. An empty directory is different from a failed request.

**Workspace loading:** load relevant feeds with bounded concurrency; cache per signed-in session and never cache failures as successes. Keep unrelated data usable during a partial failure. Do not perform operational writes while opening a dashboard.

**Grouped Sunday actions:** record results per child, show partial success, and keep unresolved children selected. Never infer group success from the last result. Care notes must read persisted household information; absence of a note is not confirmation that a child has no care needs.

**Offline work:** scope by account and church, serialize queue edits, remove only acknowledged records, and preserve rejected work with its error. Use the same idempotency key on initial submission and replay. Never assign unowned legacy work to a newly signed-in account automatically.

**Authorization:** derive current staff authority from the member record on each request. Revoke sessions after credential or authority changes; enforce revocation on refresh and giving handoffs too. UI visibility complements server authorization.

## Review checklist

Verify at 390px mobile and a desktop width, with keyboard navigation and reduced motion. Exercise empty, loading, failed, successful, and partial-success states. Use synthetic data locally; financial writes, database migrations, device behavior, and peak Sunday capacity need separate staging evidence.
