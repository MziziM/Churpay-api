import test from "node:test";
import assert from "node:assert/strict";
import zlib from "node:zlib";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { decodeReport, parsePlayInstalls, parseAppleDownloads, appleConfig } = await import("../src/app-store-stats.js");
const { weekOf, weeklyDownloads, sumDays } = await import("../src/routes.super-app-stats.js");

test("a Play install report (UTF-16 CSV) becomes a row a day", () => {
  const csv = "Date,Package Name,Daily Device Installs,Daily Device Uninstalls,Daily Device Upgrades,Total User Installs,Daily User Installs,Daily User Uninstalls,Active Device Installs\n2026-10-01,com.churgroup.churpaydemo,4,1,2,300,4,1,151\n2026-10-02,com.churgroup.churpaydemo,\"1,204\",0,0,300,3,0,152\n";
  const buf = Buffer.concat([Buffer.from([0xff, 0xfe]), Buffer.from(csv, "utf16le")]);
  assert.deepEqual(parsePlayInstalls(decodeReport(buf)), [
    { day: "2026-10-01", downloads: 4, uninstalls: 1, updates: 2, activeDevices: 151 },
    { day: "2026-10-02", downloads: 1204, uninstalls: 0, updates: 0, activeDevices: 152 },
  ]);
});

test("an Apple App Downloads file counts our app's first downloads, redownloads and updates by day", () => {
  const tsv = ["Date\tApp Name\tApp Apple Identifier\tDownload Type\tTerritory\tCounts", "2026-10-13\tChurPay\t6759453825\tFirst-time download\tZA\t3", "2026-10-13\tChurPay\t6759453825\tFirst-time download\tBW\t1",
    "2026-10-13\tChurPay\t6759453825\tRedownload\tZA\t2", "2026-10-13\tChurPay\t6759453825\tAuto-update\tZA\t5", "2026-10-13\tChurPay\t6759453825\tManual update\tZA\t1", "2026-10-14\tChurPay\t6759453825\tFirst-time download\tZA\t2", "2026-10-13\tOther\t111\tFirst-time download\tZA\t50"].join("\n");
  const days = parseAppleDownloads(zlib.gunzipSync(zlib.gzipSync(tsv)).toString("utf8"), "6759453825");
  assert.deepEqual(Object.fromEntries(days), { "2026-10-13": { downloads: 4, redownloads: 2, updates: 6 }, "2026-10-14": { downloads: 2, redownloads: 0, updates: 0 } });
});

test("the App Store says what is missing", () => {
  assert.deepEqual(appleConfig({ APP_STORE_CONNECT_KEY_ID: "5L6ZTB9V9Z" }).missing, ["issuer ID", "key file"]);
});

test("downloads add up by week (Monday first)", () => {
  assert.equal(weekOf("2026-10-15"), "2026-10-12");
  const weeks = weeklyDownloads([{ day: "2026-10-13", store: "PLAY", downloads: 3 }, { day: "2026-10-14", store: "APP_STORE", downloads: 2 }, { day: "2026-10-06", store: "PLAY", downloads: 1 }], 2, new Date("2026-10-15T10:00:00Z"));
  assert.deepEqual(weeks, [{ weekStart: "2026-10-05", play: 1, appStore: 0 }, { weekStart: "2026-10-12", play: 3, appStore: 2 }]);
});

test("Growth › App compares the last 30 days with the 30 before (2026-12-10)", () => {
  const today = new Date("2026-12-10T10:00:00Z");
  const rows = [
    { day: "2026-12-09", store: "PLAY", downloads: 4 }, { day: "2026-11-10", store: "PLAY", downloads: 2 },
    { day: "2026-11-09", store: "PLAY", downloads: 7 }, { day: "2026-10-11", store: "PLAY", downloads: 1 },
    { day: "2026-10-10", store: "PLAY", downloads: 50 }, { day: "2026-11-20", store: "APP_STORE", downloads: 9 },
  ];
  assert.equal(sumDays(rows, "PLAY", 30, 0, "downloads", today), 6);
  assert.equal(sumDays(rows, "PLAY", 60, 30, "downloads", today), 8);
  assert.equal(sumDays(rows, "APP_STORE", 60, 30, "downloads", today), 0);
});

test("a phone's app version is kept only when it looks like one (Versions in use, 2026-12-10)", async () => {
  const { pushTokenAppVersion } = await import("../src/routes.notifications.js");
  assert.deepEqual(pushTokenAppVersion({ appVersion: "1.0.9", appUpdateId: "a1b2-c3", appUpdateAt: "2026-12-08T10:00:00Z" }), { version: "1.0.9", updateId: "a1b2-c3", updateAt: "2026-12-08T10:00:00.000Z" });
  assert.deepEqual(pushTokenAppVersion({}), { version: null, updateId: null, updateAt: null });
  assert.deepEqual(pushTokenAppVersion({ appVersion: "<script>", appUpdateId: "x" }), { version: null, updateId: null, updateAt: null });
  assert.equal(pushTokenAppVersion({ appVersion: "1.0.9", appUpdateId: "bad id!", appUpdateAt: "never" }).updateId, null);
  assert.equal(pushTokenAppVersion({ appVersion: "1.0.9", appUpdateAt: "2099-01-01" }).updateAt, null);
});
