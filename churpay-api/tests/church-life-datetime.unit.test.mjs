import assert from "node:assert/strict";
import test from "node:test";

import { parseChurchLifeDateTime } from "../src/church-life-datetime.js";

test("timezone-less church service time is interpreted in Johannesburg", () => {
  const parsed = parseChurchLifeDateTime("2026-07-25T09:00:00", {
    timezone: "Africa/Johannesburg",
  });
  assert.equal(parsed?.toISOString(), "2026-07-25T07:00:00.000Z");
});

test("explicit service timezone is preserved", () => {
  const parsed = parseChurchLifeDateTime("2026-07-25T09:00:00+02:00", {
    timezone: "Africa/Johannesburg",
  });
  assert.equal(parsed?.toISOString(), "2026-07-25T07:00:00.000Z");
});

test("invalid church service time is rejected", () => {
  assert.equal(
    parseChurchLifeDateTime("not-a-date", {
      timezone: "Africa/Johannesburg",
    }),
    null
  );
});
