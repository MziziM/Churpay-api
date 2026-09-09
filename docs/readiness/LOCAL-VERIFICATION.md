# Local verification and acceptance boundaries

Work is on `codex/large-church-readiness-2026-09-08` in the isolated readiness checkout. The existing release checkout and its brand assets are preserved. Nothing has been deployed.

## Repeatable checks

Use Node 20 and PostgreSQL 16. Create an empty **local** database with a name ending in `_test`. Set `DATABASE_URL` to that database and `ALLOW_LOCAL_READINESS=1`. Do not load a production `.env` file. Run from `churpay-api`:

```sh
node scripts/readiness-verify.mjs --bootstrap
```

For later runs against that same database, omit `--bootstrap`. The runner rejects remote hosts, non-test database names and the wrong Node major version. It applies migration lint and migrations, runs the API tests enabled for the disposable database, parses changed JavaScript/JSX and inline scripts, runs web tests and makes a production web build. Tests requiring provider or device credentials remain skipped and must not be represented as passed.

The historical migration chain starts with alterations to core tables. The repository does not contain a usable deployed core schema. `tests/fixtures/legacy-core.sql` is an explicitly synthetic baseline for local checks. A successful run does **not** establish production schema parity.

## Synthetic staff workspace

With the same disposable database and `NODE_ENV=test`, run:

```sh
node scripts/readiness-dev-server.mjs
```

Open `http://127.0.0.1:8767/__readiness`. It creates a synthetic church, staff roles, 155 directory records plus staff, one household and a Sunday service. Role links issue local test sessions. The entry point is separate from the production server and binds only to loopback. External fetch calls fail. No provider credentials or real contact details belong in this database.

The fixture server mounts selected actual application routers. Unmounted public/provider routes and differences in the synthetic core can show feed errors; record those explicitly rather than inventing successful data. It is a test workbench, not a complete deployed environment.

## Read workload

While the fixture server is running:

```sh
node scripts/readiness-load.mjs
```

Defaults: 300 GET requests, 10 concurrent clients, 10-second request timeout. Optional limits: `READINESS_REQUESTS` up to 10,000 and `READINESS_CONCURRENCY` up to 50. Routes cover directory paging, planning, emergency roster and groups. Local acceptance targets are zero failed requests, p95 ≤ 1.5 seconds and p99 ≤ 3 seconds. The result is written to `.readiness/load-result.json`. Tokens are not printed. The harness rejects remote targets and does not send writes.

Observed on 8 September: 300 reads / concurrency 10 / zero failures / p95 21 ms / p99 35 ms. This is a small local fixture on the development machine, not evidence of large-church deployed capacity.

## Backup restore rehearsal

After other test writers finish, with PostgreSQL tools on PATH:

```sh
node scripts/readiness-restore.mjs
```

The script dumps the selected local test database, creates a separate `readiness_restore_<timestamp>_test` database and restores into it. It never drops or overwrites a database. It reports the backup path, restored database name, elapsed time and count comparisons for people, households, check-ins, plans, audit, payment intents and transactions.

Observed on 8 September: matching counts across all eight checked tables; about 1.6 seconds. Finance tables in this fixture were empty. This demonstrates the mechanics of the synthetic restore, not reconciled money or disaster recovery for production. Temporary backups and restored databases remain available for inspection; remove only the explicitly named disposable resources when finished.

## Production acceptance still required

| Check | Responsible role | Required evidence |
| --- | --- | --- |
| Deployed schema/build | Engineering release owner | Schema-only comparison, applied migration ledger, build provenance and rollback rehearsal |
| Campus authority | Church administrator and security owner | Allowed/denied matrix using actual campus scopes and specialist roles |
| Hardware | Children’s lead and device owner | Actual iOS/Android camera, printer, scanner, biometric, notification and offline/restart tests |
| Payment lifecycle | Finance owner and engineering | Sandbox giving, delayed/duplicate/out-of-order callbacks, cancellation, refunds, recurring payments and settlement reconciliation |
| Historical migration | Church data owner | Source-to-target counts, sampled households, custom fields, duplicates, errors and history totals; signed exception list |
| Financial records | Responsible finance/payroll professional | Ledger, bank, payroll, certificates and opening balances reconciled and approved |
| Support | Church incident owner and platform support owner | Names, staffed hours, response targets, contact route and escalation drill |
| Capacity | Operations owner | Intended church volume, realistic read/write mix, resource usage, observed p95/p99, error budget and burst/restart results |
| Recovery | Infrastructure owner | Restore encrypted deployed backup into an isolated environment; check balances, files, keys, audit history and measured recovery time/loss window |
| Pilot | Church accountable owner | Full weekly cycles, unassisted staff tasks, incidents, fixes and explicit acceptance |

No real payment, message, production write, deployment or professional sign-off is implied by the local checks. Record external acceptance with actual named people; do not substitute role labels for an agreed owner.

## Child safety rollout

Collector reviews are now required before ordinary release. Existing child records begin with unknown allergy information and unreviewed collectors. Before using this release in a live children’s desk, the church must review those records and practice the supervised exception route. Do not disable the guard to handle migration omissions. Restricted medical detail is excluded from general label text; labels indicate that a team member must check the roster with the guardian.

The database records each child’s release atomically, including a shared-code family update. Repeating an individual release returns the existing outcome without creating a second release record. Printer failure must not trigger another check-in; reprint or recover the existing pickup code.

Exceptional pickup reviews require a different authorised administrator from the requester. The existing pastor role does not gain child-contact or pickup permissions. Approval stores a guardian in-app notice in the release transaction; actual push/WhatsApp delivery remains a separate acceptance check.

## Security release consequence

The verification regression fix removes session issuance for already-verified accounts presented with an unchecked code. Verification challenges now authenticate at most once. Migration `20260908_1600__retire_pre_verification_fix_sessions.sql` signs existing members out once to retire sessions that could have been issued before the fix. The native and browser verification screens route already-verified users back to ordinary sign-in. Communicate the one-time sign-in requirement before an authorised deployment.

## Event and household continuation

The fixture workbench now also includes a free household event, a separate synthetic review-needed refund, and a second member for waitlist rehearsal. The synthetic payment row is display/test data; no provider payment or refund occurred. Earlier backup evidence described the earlier fixture without payment rows and must not be read as a financial restore rehearsal of this later fixture.

Browser paths:

- Staff: Church Life → Events → Open household registration and waitlist. Enable the free event, review its information, inspect bookings, reject an over-capacity confirmation, and confirm the first waiting household after places are released.
- Member: Events → household registration/Your household bookings. Select linked attendees, review information, opt into the waitlist, inspect separate tickets, and cancel the whole household. Notifications show saved confirmation/cancellation notices.
- Staff refunds: Finance → Expenses → Event ticket refunds. Member refunds: Events → Ticket refunds. The fixture has a review-needed result with no provider action.

Actual PostgreSQL tests cover concurrent retry references, capacity, separate assigned seats, ownership, consent updates, queue order, duplicate staff confirmations, active-event versus closed-event visibility, atomic audit-failure rollback, refund claim failure before the provider, refund result-save failure after provider acceptance, cancellation after a new ticket purchase on a reused registration, member/church isolation, and paging beyond 50 records. The latest full run is 242 API tests (225 passed, 0 failed, 17 skipped), two web tests passed, 180 migrations passed and the web build passed.

The native household event screen is wired into Church Life and parsed by the verification runner. Its device rendering, navigation, accessibility, background/restart behaviour and ticket opening remain external/native acceptance work. Paid household checkout and provider settlement/refund reconciliation are still incomplete. No production readiness conclusion follows from these local rehearsals.

Observed fixture limitation: the Expenses page loaded expenses, audit history and the new refund queue, while its background giving feed reported a load error. The fixture server mounts selected routers; this is not an accepted full Finance feed rehearsal.


## Classic parity verification — latest run

After integrating all ten shared beta workspaces into Classic: 248 API tests, 231 passed, zero failed, 17 skipped; two web tests passed; 180 migrations and the web build passed. Browser evidence and the complete feature map are in [Classic portal parity](CLASSIC-PORTAL-PARITY.md). The fixture workbench supports `?role=admin&portal=classic` and the specialist-role equivalents. Classic deep links survive reload. No provider or production action occurred.
