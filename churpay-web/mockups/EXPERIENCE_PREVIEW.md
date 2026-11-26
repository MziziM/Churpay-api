# Churpay — direction 02

Open `/mockups/experience-preview.html` through the existing Vite server. The current React preview implements the shared workspace shell, Overview and Transactions. It includes search, status/fund/date/method/amount filters, sorting, pagination, selection, CSV export, transaction details, a related-member view, cash confirmation and audit history. Loading and error states are available through the Preview state control.

All records are deterministic samples. Confirmation changes memory only and resets on reload. Other navigation destinations explain the next stage; they will be designed after approval of this direction, as requested in the brief. This is not deployed or connected to live payments.

The source lives in `src/preview/`. Inter is bundled locally from the existing project dependency; Churpay brand assets are reused. The implementation plan is in `src/preview/IMPLEMENTATION_PLAN.md`; visual evidence is in `output/review/2026-09-10-design/direction-02/` at repository root. The previous eight-screen concept is preserved below as direction 01.

---

# Archived direction 01

Interactive design concept using sample church data. Open with the website's Vite development server at `/mockups/experience-preview-v1.html`.

Eight destinations are available in the navigation:

1. **Staff workspace:** switch administrator, treasurer and children's-team views; open priorities.
2. **People & households:** search/filter the directory, inspect person/household/activity panels, save a sample note, add a sample person, export sample CSV.
3. **Finance:** review a sample expense and match a deposit.
4. **Member app:** home, church life, volunteer response, activity and profile.
5. **Giving:** amount/fund/frequency → review → pending status/recovery → sample receipt.
6. **Church setup:** church profile, team, import, verification checklist and first service.
7. **Sunday kiosk:** select children, check in, inspect label, verify pickup code **4342**, and release selected children.
8. **Design system:** typography, color, buttons, loading/success/error states, focus and confirmation.

The concept has no API calls or payment provider connection. Sample changes exist in page memory and reset on reload. CSV export contains only sample records. No invitations, prayer requests, print jobs, payments or real account changes are transmitted.

The preview uses the existing Codec Pro fonts, Churpay logo and member photograph from the website's public assets. It is separate from the production application routes and has not been deployed.
