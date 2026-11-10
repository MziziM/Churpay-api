import { Client, Pool, types } from "pg";
import { notePeriodLockError } from "./finance-close.js";

const connectionString = process.env.DATABASE_URL;
const insecureFlag = (process.env.PGSSLINSECURE || "").toLowerCase();
const insecure = ["1", "true", "yes", "on"].includes(insecureFlag);
const isProduction = (process.env.NODE_ENV || "").toLowerCase() === "production";
const rawCa = process.env.DATABASE_CA_CERT || process.env.DATABASE_SSL_CA || "";
const ca = rawCa ? String(rawCa).replace(/\\n/g, "\n") : "";
const appRole = String(process.env.RUNTIME_ROLE || process.env.APP_ROLE || "all")
  .trim()
  .toLowerCase();

function parsePositiveIntEnv(name, fallback) {
  const n = Number(process.env[name]);
  return Number.isFinite(n) && n > 0 ? Math.trunc(n) : fallback;
}

const fallbackPoolMax = appRole === "worker" ? 8 : 20;
const poolMax = parsePositiveIntEnv(
  appRole === "worker" ? "PGPOOL_WORKER_MAX" : "PGPOOL_API_MAX",
  parsePositiveIntEnv("PGPOOL_MAX", fallbackPoolMax)
);
const poolIdleTimeoutMillis = parsePositiveIntEnv("PGPOOL_IDLE_TIMEOUT_MS", 30000);
const poolConnectionTimeoutMillis = parsePositiveIntEnv("PGPOOL_CONNECTION_TIMEOUT_MS", 10000);
const poolMaxUses = parsePositiveIntEnv("PGPOOL_MAX_USES", 7500);

if (!connectionString) throw new Error("DATABASE_URL is missing");

let dbUrl;
try {
  dbUrl = new URL(connectionString);
} catch (e) {
  throw new Error(`Invalid DATABASE_URL: ${e?.message || e}`);
}

if (isProduction && insecure) {
  throw new Error("PGSSLINSECURE is not allowed in production; configure DATABASE_CA_CERT for strict TLS");
}

// Explicitly build config to avoid sslmode quirks.
const ssl = isProduction
  ? ca
    ? { ca, rejectUnauthorized: true, minVersion: "TLSv1.2" }
    : { rejectUnauthorized: true, minVersion: "TLSv1.2" }
  : ca
  ? { ca, rejectUnauthorized: true, minVersion: "TLSv1.2" }
  : insecure
  ? { rejectUnauthorized: false }
  : undefined;

const pool = new Pool({
  // SQL DATE represents a calendar day, not local midnight. Converting it to
  // Date shifts it across days when JSON serializes in UTC (e.g. Johannesburg).
  // Timestamp parsers retain their existing behavior.
  types: {
    getTypeParser(oid, format) {
      if (oid === types.builtins.DATE && format !== "binary") return (value) => value;
      return types.getTypeParser(oid, format);
    },
  },
  host: dbUrl.hostname,
  port: dbUrl.port ? Number(dbUrl.port) : 5432,
  user: decodeURIComponent(dbUrl.username || ""),
  password: decodeURIComponent(dbUrl.password || ""),
  database: (dbUrl.pathname || "/").replace(/^\//, ""),
  ssl,
  max: poolMax,
  idleTimeoutMillis: poolIdleTimeoutMillis,
  connectionTimeoutMillis: poolConnectionTimeoutMillis,
  maxUses: poolMaxUses,
});

if (!isProduction) {
  console.log("DB SSL:", {
    insecure,
    hasCA: !!ca,
    strictTLS: !!ssl?.rejectUnauthorized,
    usingSystemCAStore: isProduction && !ca && !!ssl?.rejectUnauthorized,
    appRole,
    host: dbUrl.hostname,
    port: dbUrl.port || 5432,
    poolMax,
    poolIdleTimeoutMillis,
    poolConnectionTimeoutMillis,
    poolMaxUses,
  });
}

pool.on("error", (err) => {
  console.error("[db] unexpected pool error", err?.message || err, err?.stack);
});

// A missing table or column (a migration that did not run on this server) is caught by many routes and answered
// 503 "not available yet" without saying which. Say it once per process, with the start of the query, so the error
// alerts name the missing piece instead of "Answered 503 without logging why" (2026-09-29).
const SCHEMA_ERROR_CODES = new Set(["42P01", "42703", "42883"]);
const schemaErrorsSeen = new Set();
function noteSchemaError(err, text) {
  if (!SCHEMA_ERROR_CODES.has(err?.code)) return;
  const key = String(err.message || err.code);
  if (schemaErrorsSeen.has(key)) return;
  schemaErrorsSeen.add(key);
  console.error("[db] schema error", key, "·", String(text || "").replace(/\s+/g, " ").trim().slice(0, 240));
}

async function query(text, params) {
  try {
    return await pool.query(text, params);
  } catch (err) {
    noteSchemaError(err, text);
    notePeriodLockError(err);
    throw err;
  }
}

async function any(text, params) {
  const res = await query(text, params);
  return res.rows;
}

// Common pg-promise style name; returns an array of rows.
async function manyOrNone(text, params) {
  return any(text, params);
}

async function one(text, params) {
  const res = await query(text, params);
  if (res.rows.length !== 1) throw new Error(`Expected 1 row, got ${res.rows.length}`);
  return res.rows[0];
}

async function oneOrNone(text, params) {
  const res = await query(text, params);
  if (res.rows.length === 0) return null;
  if (res.rows.length > 1) throw new Error(`Expected 0 or 1 row, got ${res.rows.length}`);
  return res.rows[0];
}

async function none(text, params) {
  await query(text, params);
}

// pg-promise compatibility helper used by some route/job code.
// Returns the native pg result object (rowCount, rows, etc.).
async function result(text, params) {
  return query(text, params);
}

async function clientQuery(client, text, params) {
  try {
    return await client.query(text, params);
  } catch (err) {
    noteSchemaError(err, text);
    notePeriodLockError(err);
    throw err;
  }
}

async function tx(fn) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const t = {
      query: (text, params) => clientQuery(client, text, params),
      any: async (text, params) => {
        const res = await clientQuery(client, text, params);
        return res.rows;
      },
      manyOrNone: async (text, params) => {
        const res = await clientQuery(client, text, params);
        return res.rows;
      },
      one: async (text, params) => {
        const res = await clientQuery(client, text, params);
        if (res.rows.length !== 1) throw new Error(`Expected 1 row, got ${res.rows.length}`);
        return res.rows[0];
      },
      oneOrNone: async (text, params) => {
        const res = await clientQuery(client, text, params);
        if (res.rows.length === 0) return null;
        if (res.rows.length > 1) throw new Error(`Expected 0 or 1 row, got ${res.rows.length}`);
        return res.rows[0];
      },
      none: async (text, params) => clientQuery(client, text, params),
      result: async (text, params) => clientQuery(client, text, params),
    };
    const result = await fn(t);
    await client.query("COMMIT");
    return result;
  } catch (e) {
    await client.query("ROLLBACK");
    throw e;
  } finally {
    client.release();
  }
}

async function close() {
  await pool.end();
}

// A connection of its own for LISTEN (live updates, src/realtime.js): it stays open, so it never comes from the pool.
export function createListenClient() {
  return new Client({
    host: dbUrl.hostname,
    port: dbUrl.port ? Number(dbUrl.port) : 5432,
    user: decodeURIComponent(dbUrl.username || ""),
    password: decodeURIComponent(dbUrl.password || ""),
    database: (dbUrl.pathname || "/").replace(/^\//, ""),
    ssl,
    keepAlive: true,
  });
}

export const db = { query, any, manyOrNone, one, oneOrNone, none, result, tx, close };
export default db;
