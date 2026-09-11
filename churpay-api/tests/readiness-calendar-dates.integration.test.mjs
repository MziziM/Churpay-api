import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";

const enabled = process.env.TEST_READINESS_DB === "1";
test("database calendar days survive JSON unchanged across server timezones", { skip: !enabled }, () => {
  const url = new URL(process.env.DATABASE_URL);
  assert.ok(["127.0.0.1", "localhost"].includes(url.hostname) && url.pathname.endsWith("_test"));
  const moduleUrl = new URL("../src/db.js", import.meta.url).href;
  const code = `
    import assert from 'node:assert/strict';
    const {db}=await import(${JSON.stringify(moduleUrl)});
    try {
      const row=await db.one("select date '2026-09-08' as service_day, date '2024-02-29' as birth_day, date '2026-03-08' as payroll_day, timestamptz '2026-09-08 08:00:00+02' as starts_at");
      assert.equal(row.service_day,'2026-09-08');
      assert.equal(row.birth_day,'2024-02-29');
      assert.equal(row.payroll_day,'2026-03-08');
      assert.ok(row.starts_at instanceof Date);
      assert.equal(row.starts_at.toISOString(),'2026-09-08T06:00:00.000Z');
      const wire=JSON.parse(JSON.stringify(row));
      assert.equal(wire.service_day,'2026-09-08');
      assert.equal(wire.birth_day,'2024-02-29');
      assert.equal(wire.payroll_day,'2026-03-08');
    } finally { await db.close(); }
  `;
  for (const timezone of ["UTC", "Africa/Johannesburg", "America/Los_Angeles"]) {
    const result = spawnSync(process.execPath, ["--input-type=module", "-e", code], {
      env: { ...process.env, TZ: timezone },
      encoding: "utf8",
      timeout: 15000,
    });
    assert.equal(result.status, 0, `${timezone}: ${result.stderr || result.error || result.stdout}`);
  }
});
