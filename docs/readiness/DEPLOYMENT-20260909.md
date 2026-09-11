# Classic and Beta production deployment — 9 September 2026

Deployed with explicit user authorization for both portals.

- Release: `PROD-20260909-classic-beta`, application commit `072ab31b`.
- Classic: https://api.churpay.com/admin/
- Beta: https://api.churpay.com/admin/beta.html
- Canonical `churpay-api/scripts/deploy-prod-from-mac.sh` ran from the isolated implementation checkout with `SYNC_PORTAL_STATIC=1`; clean-tree and tagged-release guards remained enabled.
- Scope: API, shared backend routes, migrations, Classic, Beta and shared static assets. No native-store/OTA release or separate churpay.com web bundle deployment.

## Backup and release checks

Production file SHA-256 comparisons confirmed all changed application files matched the release base before deployment. No production source export was performed; hash comparison was used for drift inspection.

Private server-side backup: `/var/backups/churpay/classic-beta-20260909`.

- Database: `before-release-pg18.dump`, 13,399,768 bytes; custom-format archive listing verified with PostgreSQL 18 pg_restore. This is archive verification, not a completed production restore rehearsal.
- Application: `api-before-release.tar.gz`, 7,958,897 bytes; node_modules and environment files excluded. Backups remained on the server with restricted permissions.
- Installed PostgreSQL client 18.6 and its libpq dependency from the official signed PostgreSQL repository to match the managed database. Used a temporary repository entry; no PostgreSQL server installation.

The deploy applied all 16 new migrations, then confirmed 180 migration files with zero drift. A follow-up check using `NODE_ENV=production` confirmed zero pending migrations and zero drift against the running service's configuration. Both API instances and the worker were online after reload; PM2 state was saved.

## Live verification

- Exact SHA-256 match for Classic index, Beta, Classic app, workspace controller/CSS, planning/CSS, child safety, groups, migrations/import format, support, household events, refunds and staff guide: 15 assets passed.
- Classic root and Church Life, People, Finance and Setup workspace deep links returned HTTP 200 with the new controller.
- Eight shared endpoints (planning, child safety, groups, migration, support, activation, household events and refunds) returned HTTP 401 without credentials.
- Public/local health and required schema checks passed.
- Existing read-only public smoke passed: health, give context, projects, jobs, church search, onboarding join-code suggestion and retired PayFast ITN behavior.

No authenticated production workflows or live financial writes were performed. Local functional/browser verification is recorded in CLASSIC-PORTAL-PARITY.md and LOCAL-VERIFICATION.md. Existing provider/device acceptance and incomplete paid-household work remain separate.

The session security migration retires existing sessions once; users need to sign in again. Production npm install reported six dependency advisories (three moderate, three high); dependency versions were unchanged by this release and no automatic breaking dependency update was attempted.

## Recovery reference

The prior application archive and database dump remain in the backup directory. Do not automatically restore the full database over post-release activity. Application rollback must account for additive migrations and the session-security change; investigate a specific failure before selecting code rollback or database recovery.
