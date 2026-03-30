import { db } from "../db.js";

const REQUIRED_PAYMENT_COLUMNS = [
  "provider",
  "provider_intent_ref",
  "status",
  "source",
  "church_id",
  "amount",
  "currency",
  "metadata",
  "created_at",
  "updated_at",
];

const REQUIRED_PAYMENT_EVENT_COLUMNS = [
  "provider",
  "provider_event_id",
  "type",
  "status",
  "payload",
  "metadata",
  "payload_hash",
  "occurred_at",
  "created_at",
];

const REQUIRED_MIGRATIONS = [
  "20260223_1300__payment_intents_source_event_ticket.sql",
  "20260224_0100__payment_events_audit.sql",
  "20260224_0200__payment_intents_provider_normalization.sql",
  "20260224_0300__webhook_inbox.sql",
  "20260224_0400__payment_reconciliation_incidents.sql",
  "20260224_0500__webhook_alert_incidents.sql",
];

const REQUIRED_WEBHOOK_INBOX_COLUMNS = [
  "provider",
  "endpoint",
  "idempotency_key",
  "status",
  "attempt_count",
  "next_attempt_at",
  "payload_hash",
  "headers_json",
  "query_json",
  "body_json",
  "raw_body",
  "created_at",
  "updated_at",
];

const REQUIRED_PAYMENT_RECONCILE_COLUMNS = [
  "intent_id",
  "provider",
  "issue_code",
  "status",
  "severity",
  "details",
  "first_seen_at",
  "last_seen_at",
  "resolved_at",
  "created_at",
  "updated_at",
];

const REQUIRED_WEBHOOK_ALERT_COLUMNS = [
  "provider",
  "issue_code",
  "scope_key",
  "church_id",
  "status",
  "severity",
  "details",
  "first_seen_at",
  "last_seen_at",
  "resolved_at",
  "last_notified_at",
  "notify_count",
  "created_at",
  "updated_at",
];

function normalize(value) {
  return String(value || "").trim();
}

async function hasTable(tableName) {
  const row = await db.one(
    `
    select exists (
      select 1
      from information_schema.tables
      where table_schema = 'public' and table_name = $1
    ) as ok
    `,
    [tableName]
  );
  return Boolean(row?.ok);
}

async function listColumns(tableName) {
  const rows = await db.manyOrNone(
    `
    select column_name
    from information_schema.columns
    where table_schema = 'public' and table_name = $1
    `,
    [tableName]
  );
  return new Set((rows || []).map((row) => normalize(row.column_name)));
}

function migrationDriftError(message) {
  const err = new Error(`MIGRATION_DRIFT: ${message}`);
  err.code = "MIGRATION_DRIFT";
  return err;
}

export async function assertPaymentSchemaReady() {
  const enforce = !["0", "false", "no", "off"].includes(String(process.env.ENFORCE_PAYMENT_SCHEMA_GUARD || "1").toLowerCase());
  if (!enforce) return;

  const hasMigrationsTable = await hasTable("schema_migrations");
  if (!hasMigrationsTable) {
    throw migrationDriftError("schema_migrations table is missing");
  }

  const migrationRows = await db.manyOrNone("select filename from schema_migrations");
  const appliedMigrations = new Set((migrationRows || []).map((row) => normalize(row.filename)));
  for (const filename of REQUIRED_MIGRATIONS) {
    if (!appliedMigrations.has(filename)) {
      throw migrationDriftError(`required migration not applied: ${filename}`);
    }
  }

  if (!(await hasTable("payment_intents"))) {
    throw migrationDriftError("payment_intents table is missing");
  }
  const paymentIntentColumns = await listColumns("payment_intents");
  for (const column of REQUIRED_PAYMENT_COLUMNS) {
    if (!paymentIntentColumns.has(column)) {
      throw migrationDriftError(`payment_intents missing column ${column}`);
    }
  }

  if (!(await hasTable("payment_events"))) {
    throw migrationDriftError("payment_events table is missing");
  }
  const paymentEventColumns = await listColumns("payment_events");
  for (const column of REQUIRED_PAYMENT_EVENT_COLUMNS) {
    if (!paymentEventColumns.has(column)) {
      throw migrationDriftError(`payment_events missing column ${column}`);
    }
  }

  if (!(await hasTable("webhook_inbox"))) {
    throw migrationDriftError("webhook_inbox table is missing");
  }
  const webhookInboxColumns = await listColumns("webhook_inbox");
  for (const column of REQUIRED_WEBHOOK_INBOX_COLUMNS) {
    if (!webhookInboxColumns.has(column)) {
      throw migrationDriftError(`webhook_inbox missing column ${column}`);
    }
  }

  if (!(await hasTable("payment_reconciliation_incidents"))) {
    throw migrationDriftError("payment_reconciliation_incidents table is missing");
  }
  const paymentReconcileColumns = await listColumns("payment_reconciliation_incidents");
  for (const column of REQUIRED_PAYMENT_RECONCILE_COLUMNS) {
    if (!paymentReconcileColumns.has(column)) {
      throw migrationDriftError(`payment_reconciliation_incidents missing column ${column}`);
    }
  }

  if (!(await hasTable("webhook_alert_incidents"))) {
    throw migrationDriftError("webhook_alert_incidents table is missing");
  }
  const webhookAlertColumns = await listColumns("webhook_alert_incidents");
  for (const column of REQUIRED_WEBHOOK_ALERT_COLUMNS) {
    if (!webhookAlertColumns.has(column)) {
      throw migrationDriftError(`webhook_alert_incidents missing column ${column}`);
    }
  }
}

export default assertPaymentSchemaReady;
