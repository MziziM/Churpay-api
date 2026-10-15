import test from "node:test";
import assert from "node:assert/strict";
import zlib from "node:zlib";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { decodeReport, parsePlayInstalls, parseAppleDownloads, appleConfig } = await import("../src/app-store-stats.js");
const { weekOf, weeklyDownloads } = await import("../src/routes.super-app-stats.js");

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
