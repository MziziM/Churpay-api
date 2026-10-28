// Kids wristbands (founder 2026-10-28: "build it but if the churches dont want bands they continue as before").
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import {
  BAND_ALPHABET, BAND_PACK_SIZE, attachBand, bandCheckChar, bandPrinterCsv, kidBandsFor, makeBandCodes,
  nextBatchId, normalizeBandCode, packIdFor, showBandCode,
} from "../src/kid-bands.js";

const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("codes: 31 characters nobody mixes up, 5 random and a check character", () => {
  assert.equal(BAND_ALPHABET.length, 31);
  assert.doesNotMatch(BAND_ALPHABET, /[01OIL]/);
  const codes = makeBandCodes(2000);
  assert.equal(new Set(codes).size, 2000, "never the same code twice");
  for (const c of codes) assert.equal(normalizeBandCode(c), c);
  assert.equal(normalizeBandCode(`cpk:${codes[0].toLowerCase()}`), codes[0], "the QR holds CPK: and the code");
  assert.equal(normalizeBandCode(showBandCode(codes[0])), codes[0], "typed with the dash");
  assert.equal(showBandCode("TKZ349"), "TKZ-349");
});

test("codes: one wrong character or two swapped neighbours is never a real band", () => {
  for (const c of makeBandCodes(300)) {
    for (let i = 0; i < 6; i += 1) {
      for (const ch of BAND_ALPHABET) {
        if (ch === c[i]) continue;
        assert.equal(normalizeBandCode(c.slice(0, i) + ch + c.slice(i + 1)), "", `${c} with ${ch} at ${i}`);
      }
    }
    for (let i = 0; i < 5; i += 1) {
      if (c[i] === c[i + 1]) continue;
      const swapped = c.slice(0, i) + c[i + 1] + c[i] + c.slice(i + 2);
      assert.equal(normalizeBandCode(swapped), "", `${c} swapped at ${i}`);
    }
  }
  assert.equal(normalizeBandCode("1234"), "", "a family pickup code is not a band");
  assert.equal(bandCheckChar("TKZ34"), "9");
});

test("batches and packs: B001, packs of 500, the printer's file", () => {
  assert.equal(nextBatchId(null), "B001");
  assert.equal(nextBatchId("B009"), "B010");
  assert.equal(BAND_PACK_SIZE, 500);
  assert.equal(packIdFor("B001", 0), "B001-P01");
  assert.equal(packIdFor("B001", 499), "B001-P01");
  assert.equal(packIdFor("B001", 500), "B001-P02");
  assert.equal(bandPrinterCsv([{ code: "TKZ349", packId: "B001-P01" }]), "No.,Band code,Stub code,QR code holds,Pack\r\n1,TKZ-349,TKZ-349,CPK:TKZ349,B001-P01\r\n");
});

test("a church without bands stays on stickers, even before the migration", async () => {
  assert.deepEqual(await kidBandsFor({ oneOrNone: async () => null }, "c1"), { enabled: false, left: 0 });
  const missing = { oneOrNone: async () => { throw Object.assign(new Error("no table"), { code: "42P01" }); } };
  assert.deepEqual(await kidBandsFor(missing, "c1"), { enabled: false, left: 0 });
  assert.deepEqual(await kidBandsFor({ oneOrNone: async () => ({ enabled: true, left: 480 }) }, "c1"), { enabled: true, left: 480 });
});

function fakeDb(band, checkIn) {
  const writes = [];
  const t = {
    oneOrNone: async (sql) => (/from kid_bands/.test(sql) ? band : checkIn),
    none: async (sql, params) => { writes.push({ sql, params }); },
  };
  return { writes, tx: (fn) => fn(t) };
}
const [CODE] = makeBandCodes(1);

test("putting a band on a child: only this church's unused bands", async () => {
  await assert.rejects(attachBand(fakeDb(null, null), { churchId: "c1", checkInId: "k1", code: "ABC" }), { code: "BAND_INVALID", status: 422 });
  await assert.rejects(attachBand(fakeDb(null, null), { churchId: "c1", checkInId: "k1", code: CODE }), { code: "BAND_UNKNOWN" });
  await assert.rejects(attachBand(fakeDb({ church_id: "c2", status: "NEW" }, null), { churchId: "c1", checkInId: "k1", code: CODE }), { code: "BAND_OTHER_CHURCH" });
  await assert.rejects(attachBand(fakeDb({ church_id: null, status: "NEW" }, null), { churchId: "c1", checkInId: "k1", code: CODE }), { code: "BAND_OTHER_CHURCH" }, "a pack not given yet works nowhere");
  await assert.rejects(attachBand(fakeDb({ church_id: "c1", status: "USED", checkin_id: "k0", used_at: "2026-11-01T08:00:00Z" }, null), { churchId: "c1", checkInId: "k1", code: CODE }), /already used on 0?1 Nov/);
  await assert.rejects(attachBand(fakeDb({ church_id: "c1", status: "VOID" }, null), { churchId: "c1", checkInId: "k1", code: CODE }), { code: "BAND_VOID" });
  await assert.rejects(attachBand(fakeDb({ church_id: "c1", status: "NEW" }, { id: "k1", checked_out_at: "2026-11-01T10:00:00Z" }), { churchId: "c1", checkInId: "k1", code: CODE }), { code: "ALREADY_PICKED_UP" });

  const ok = fakeDb({ church_id: "c1", status: "NEW" }, { id: "k1", band_code: null, checked_out_at: null });
  assert.deepEqual(await attachBand(ok, { churchId: "c1", checkInId: "k1", code: `CPK:${CODE}` }), { bandCode: CODE, replaced: null });
  assert.match(ok.writes[0].sql, /status = 'USED'/);
  assert.match(ok.writes[1].sql, /set band_code/);

  const torn = fakeDb({ church_id: "c1", status: "NEW" }, { id: "k1", band_code: "OLD222", checked_out_at: null });
  assert.equal((await attachBand(torn, { churchId: "c1", checkInId: "k1", code: CODE })).replaced, "OLD222");
  assert.match(torn.writes[0].sql, /status = 'VOID'/, "a torn band is cancelled");
  assert.deepEqual((await attachBand(fakeDb({ church_id: "c1", status: "USED", checkin_id: "k1" }, null), { churchId: "c1", checkInId: "k1", code: CODE })).already, true);
});

test("check-in, pickup and the app carry the band; stickers stay the default", async () => {
  const pay = await read("../src/routes.payments.js");
  assert.equal((pay.match(/cc\.band_code as "bandCode",/g) || []).length, 4);
  assert.match(pay, /bandCode: row\?\.bandCode \? showBandCode\(row\.bandCode\) : null/);
  assert.match(pay, /"\/admin\/church-life\/children-check-ins\/:checkInId\/band"/);
  assert.match(pay, /if \(!settings\.enabled\) return res\.status\(409\)/);
  assert.match(pay, /pickupTokenForBand\(db, churchId/);
  assert.match(pay, /code: "BAND_VISITOR"/, "a band never stands in for a visiting guardian's code");
  const sup = await read("../src/routes.super.js");
  assert.match(sup, /router\.use\(createKidBandsRouter\(\{ db, requireSuperRole \}\)\)/);
  const owner = await read("../src/routes.super-kid-bands.js");
  assert.match(owner, /const requireOwner = requireSuperRole\("OWNER"\)/);
  assert.equal((owner.match(/requireOwner, wrap/g) || []).length, 6, "every owner route is owner only");

  const app = await read("../../App.js");
  assert.match(app, /const \[kidBands, setKidBands\] = useState\(\{ enabled: false, left: 0 \}\)/);
  assert.match(app, /if \(printerConfig && !\(kidBands\.enabled && householdChildId\)\)/, "a visiting child still gets the label");
  const kiosk = await read("../../src/kiosk/ChurchLifeKioskRedesign.js");
  assert.match(kiosk, /kidBands\?\.enabled === true && onAttachKidBand/);
  assert.match(kiosk, /const TYPED_MAX = bandsOn \? 6 : MAX;/);
  const portal = await read("../public/super/beta.html");
  assert.match(portal, /<script src="\/super\/kid-bands\.js\?v=/);
  assert.match(portal, /id="suGrowthKidBands" class="lock"/);
});
