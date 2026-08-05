import assert from "node:assert/strict";
import test from "node:test";

import { normalizePlatformStats } from "../src/platformStats.js";

test("platform stats preserve honest live amounts without minimum floors", () => {
  const stats = normalizePlatformStats([
    { key: "givingProcessed", value: "R 98k+", amount: 98178.75 },
    { key: "membersManaged", value: "123", amount: 123 },
    { key: "avgWeeklyAttendance", value: "59", amount: 59 },
    { key: "southAfricanBuilt", value: "100%", amount: 100 },
  ]);

  assert.deepEqual(
    stats.map(({ key, amount }) => ({ key, amount })),
    [
      { key: "givingProcessed", amount: 98178.75 },
      { key: "membersManaged", amount: 123 },
      { key: "avgWeeklyAttendance", amount: 59 },
      { key: "southAfricanBuilt", amount: 100 },
    ]
  );
});

test("platform stats omit missing or invalid values instead of inventing proof", () => {
  const stats = normalizePlatformStats([
    { key: "givingProcessed", amount: "not-a-number" },
    { key: "membersManaged", amount: 12 },
  ]);

  assert.deepEqual(stats.map(({ key, amount }) => ({ key, amount })), [
    { key: "membersManaged", amount: 12 },
  ]);
  assert.deepEqual(normalizePlatformStats(null), []);
});
