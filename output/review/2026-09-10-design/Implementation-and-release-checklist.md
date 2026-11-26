# Churpay review remediation

10 September 2026 · Local implementation and verification

The review's core entry, giving, directory, session, offline, and Sunday-operation defects now have local fixes. This is not a production sign-off: the database migrations have not been applied, production has not been deployed, and real payment/device/concurrency scenarios remain to be validated.

## Finding coverage

| Review ID | Local change | Evidence / remaining validation |
|---|---|---|
| 01 | Explicit giving foreground/background pairs; dark readable amount text on pale surfaces | Local mobile browser and computed colors; project/dark-OS release check remains |
| 02 | Visible, announced launcher validation, input focus, Churpay branding and recovery links | Empty-code browser reproduction now displays the error |
| 03 | `/members`, `/app`, and `/app/member` show member giving and app access with separate staff sign-in | Mobile browser; church/fund/project/amount query context preserved |
| 04 | First onboarding step reduced to name, country, and size; later steps collect contact, address, documents and optional logo | 390×844: first field at document y≈576, previously y≈1175; three visible required fields; no horizontal overflow |
| 05 | Clear member/staff/setup navigation and narrower specialist-planning claims | Local copy updated; live/local homepage versions still require release reconciliation |
| 06 | Server-priced payment review shows recipient, fund, gift, fee, total and applicable frequency/method/date; changed totals rejected before write | Synthetic quote R100 + R5.40 = R105.40; edit/cancel checked; no payment submitted |
| 07 | Accessible primary-action shades, focus outlines, larger native type, form controls and mobile directory actions | Scoped browser checks; not a full accessibility audit of every legacy screen |
| 08 | Group pickup handles all returned rows; native pickup/check-in preserves unresolved children and reports partial results | Regression tests exercise a failure followed by success and multi-child token completion; concurrent desks/printers still need staging |
| 09 | Current member authority checked for each request; session revocation enforced on access, refresh and giving handoffs; sign-out-all-devices action | Unit coverage; migration and real database auth scenarios required |
| 10 | Specialist roles reach their permitted staff workspace | Server role branches updated; authenticated role-by-role acceptance still required |
| 11 | Account/church-scoped serialized offline queue, rejected-work retention, truthful pending counts, idempotent prayer replay | Queue regressions; prayer replay needs migration. Unowned v1 data remains untouched; support must establish ownership before any recovery |
| 12 | Server directory search/pagination, complete paged exports, retry states, and server member search in group/volunteer/schedule assignment forms | Finds record 175 in synthetic browser data; export collects all 175 rows; stale searches and account switching tested |
| 13 | Bounded pending-payment polling with manual refresh, retained reference, history/help and explicit leave behavior | Native production bundle and source checks; real provider return and delayed-settlement scenarios remain |
| 14 | Workspace-specific feeds with a six-request concurrency ceiling and per-session cache; failed feeds retry; dashboard opening no longer prepares budgets | Regression tests. Workspace groups remain broader than individual screens; some legacy views still use shared error notices |
| 15 | Outstanding work precedes dashboard charts; specialist roles hide finance summary cards; directory screens prioritize the working table | Local synthetic admin browser. Full role-specific dashboard research/consolidation remains |
| 16 | Mobile member entry exposes both app stores and browser giving; giving context and signed-in saved-card flow retained | Browser plus platform source regressions; real iOS/Android deep-link return testing remains |
| 17 | Per-service volunteer responses, persisted household care notes, optional visitor DOB, import preparation checklist, contextual support | Ownership/status and partial-result tests; volunteer swaps/conflicts, full migration rehearsal, restore/capacity/device evidence are not claimed complete |
| 18 | Shared interaction tokens and mirror check; Codec Pro documentation corrected; form, review, directory and recovery contracts documented | `brand/EXPERIENCE_SYSTEM.md`; token mirrors match. Classic and beta portals still coexist; a complete legacy CSS/component migration is separate work |

Additional hardening: compatible API dependency updates removed all nine advisories reported during this work. Express remains on 4.22.2; its `qs` dependency is overridden to the patched 6.16 series. The final install audit reported zero known vulnerabilities across 193 packages. This audit covers `churpay-api`, not every dependency in the monorepo.

## Verification

- API tests: **200 passed, 0 failed, 17 skipped** (217 total). Full output: `api-tests-after.log`. Test API variables were cleared; the database URL pointed to an unavailable loopback test address and dotenv loading was disabled. Skipped database/API integrations were not exercised against production.
- Website: production Vite build and both tests passed.
- Native: production Hermes exports passed for iOS (1,944 modules) and Android (1,948 modules), saved under `/private/tmp/churpay-remediation-ios-20260910` and `/private/tmp/churpay-remediation-android-20260910`. Bundle success does not establish device, camera, printer or payment-provider behavior.
- Migration lint: all 166 migration files passed. API syntax, changed native/React code, and giving/admin inline scripts parsed successfully.
- Shared token mirror check and `git diff --check` passed.
- Local browser fixtures used synthetic church/member/payment data and refused write requests. They do not establish authenticated production behavior.
- The local Node runtime is 20.15.0; the existing `pdf2json` dependency requires at least 20.18.0. Verify the deployment runtime meets that requirement before release; this pass did not exercise PDF parsing.

## Visual evidence

- [Member mobile entry](fixed-member-entry-mobile.png)
- [Onboarding first viewport](fixed-onboarding-mobile.png)
- [Giving review](fixed-giving-review-mobile.png)
- [Visible launcher validation](fixed-launcher-validation-mobile.png)
- [Complete directory search](fixed-member-directory.png)

## Release sequence and acceptance

1. Review the code diff separately from pre-existing asset deletions, marketing outputs and iOS configuration changes in this working tree. Do not sweep unrelated work into the release.
2. Use an isolated staging database with representative synthetic church, staff, household and giving records. Confirm its backup can be restored before migration rehearsal.
3. Apply `20260910_1200__member_session_revocation.sql` and `20260910_1210__prayer_request_replay.sql` through the existing migration runner. The first adds a revocation timestamp and trigger; the second adds the prayer replay key and partial unique index. Both are additive, but must be exercised on a representative database before promotion.
4. Deploy the API before the updated native client: sign-out-all-devices and prayer replay depend on the new backend. Recheck old-client compatibility, including requests without `expectedTotal`. Keep database columns on application rollback; review any rollback's session-security consequences.
5. Exercise login → role/password/church change → rejected old access/refresh/handoff; sign-out-all-devices; permitted and forbidden specialist-role actions; duplicate prayer replay; network loss during grouped check-in/pickup; all-page member search/export and assignment search.
6. Exercise giving with guest and signed-in accounts, saved/new cards, once/recurring, cash and EFT where supported. Confirm fee changes require fresh review; delayed/failed provider results preserve reference and recovery; receipt/history agree with the eventual outcome. Use provider test mode.
7. Exercise iOS and Android deep links, camera permission denial, kiosk foreground/background recovery, guardian restrictions, reprints, two simultaneous desks and interrupted connectivity. Confirm unresolved children stay at the desk until release is verified.
8. Rehearse member/household migration and reconcile source counts, duplicates and relationships. Record a named migration/support owner and the restore result. Run representative Sunday capacity and cross-church isolation checks.
9. Promote only the verified application and public assets. Recheck mobile member routing, onboarding, payment review, and authenticated staff workspaces against the deployed version; the original live screenshots are a baseline, not evidence of deployment.

No production deployments, database migrations, real payments, messages, or account changes were performed in this remediation pass.
