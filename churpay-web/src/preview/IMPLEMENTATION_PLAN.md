# Churpay product preview — revised direction

## Repository audit

- Public website: React 18, React Router 6 and Vite; no web UI component library. Real routes include giving redirects, projects, shop, events, member entry, onboarding and verification.
- Staff portal: operational HTML/JavaScript applications in `churpay-api/public/admin/`; beta and classic implementations coexist. Existing financial workflows include transaction exploration, cash giving confirmation, expenses, settlements, fund balances, reports and bank reconciliation.
- Member application: React Native/Expo in `App.js`, with shared native primitives under `src/components/ui`. Native primitives cannot be directly reused as DOM components.
- API: Express/PostgreSQL. Staff feeds include `/api/admin/dashboard/totals`, `/api/admin/dashboard/transactions/recent` and reconciliation summaries. Transaction fields distinguish gift, gross, platform fee, provider fee and church net amounts.
- People/operations: members, household relationships, attendance, volunteers, care, children's check-in and verified pickup are established workflows. No invented sales pipeline, CRM lead scoring or invoicing is added.
- Authority: current member/JWT authorization, permitted portal tabs, role permissions and subscription access. This preview represents an authorized church administrator; it does not replace or bypass production authorization.
- Existing brand: Codec Pro and Churpay teal. This proposed workspace uses locally bundled Inter for compact UI text while retaining Churpay identity and teal. Existing web/native tokens coexist; the previous standalone eight-screen mockup was a design-only placeholder, not an authenticated application.

## Reference observations

Callivio reference: https://www.behance.net/gallery/225485473/Callivio-CRM-SaaS-UX-UI-Design

The case study uses slender typography, highly aligned compact controls, an asymmetric dashboard, fine separators, restrained surface depth, and a large operational panel balanced against smaller measurements. Its call-center branding, presentation graphics, promotional gradients and metrics are not reused.

## First delivery, for direction approval

1. Build reusable DOM primitives and semantic tokens within the existing React/Vite stack.
2. Replace the old preview entry with a compact application shell: grouped navigation, church context, search, notifications and account controls.
3. Build an operational finance overview: outstanding cash/processing exceptions first, derived giving totals and daily fund breakdown, recent transactions and settlement context.
4. Build the full transaction journey: searchable/sortable/filterable/paginated list, selection and CSV export, structured detail drawer, fee breakdown, related member, provider/settlement references and audit timeline. Cash confirmation operates only on in-memory sample data.
5. Verify the two screens and their detail/empty/error/loading states at desktop, tablet and mobile sizes. Get approval of this direction before propagating it into the other workflows or any production routes.

## Design thesis

Neutral, precise financial software with a compact side rail and quiet teal emphasis. Content order: attention → financial position → giving composition → transaction evidence. Interaction: 180ms drawer reveal, short selected-state transitions, and clear loading/retry feedback. Small labels support moderately sized metrics; no marketing headlines inside the workspace.

## Architecture

`tokens.css`: shared semantic foundations. `components/ui.jsx`: icons, buttons, badges, dialog and section primitives. `components/Shell.jsx`: application shell. `features/`: overview, transaction explorer and transaction detail. `data.js`: deterministic sample records with explicit financial fields. `App.jsx`: local preview state. No production API calls or business-logic rewrites.
