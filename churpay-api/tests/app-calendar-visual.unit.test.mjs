// Founder 2026-11-24: "i want calender on member to be more visual and pastor diary" → "if you add posters?" →
// "build it with services too". The member's What's on is a month with a mark on each day that has something on,
// posters first; the pastor's diary is a week and a day laid out by time.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";

const read = (p) => fs.readFileSync(new URL("../../" + p, import.meta.url), "utf8");
const cal = read("src/screens/CalendarScreen.js");
const pastor = read("src/screens/PastorScreens.js");
const cut = (src, from, to) => src.slice(src.indexOf(from), src.indexOf(to, src.indexOf(from)));

test("a month is laid out Monday first, with empty cells outside it", () => {
  const src = cut(cal, "const pad2 =", "const longDay =").replace("export function monthWeeks", "function monthWeeks");
  const monthWeeks = new Function(src + "; return monthWeeks;")();
  const nov = monthWeeks(2026, 10); // November 2026 starts on a Sunday
  assert.deepEqual(nov[0], [null, null, null, null, null, null, "2026-11-01"]);
  assert.deepEqual(nov[1][0], "2026-11-02");
  assert.equal(nov.length, 6);
  assert.deepEqual(nov[5], ["2026-11-30", null, null, null, null, null, null]);
  assert.equal(monthWeeks(2027, 1).flat().filter(Boolean).length, 28);
});

test("the member's calendar: posters first, the month, the day's list, and one activity opened with Share", () => {
  assert.match(cal, /const posters = useMemo\(\(\) => items\.filter\(\(i\) => i\.imageUrl && String\(i\.date \|\| ""\) >= today\)\.slice\(0, 8\), \[items, today\]\);/);
  assert.match(cal, /<NL\.Label>\{t\("Coming up"\)\}<\/NL\.Label>/);
  assert.match(cal, /const has = byDay\.has\(iso\) \|\| pastorByDay\.has\(iso\);/);
  assert.match(cal, /<NL\.SmallButton onPress=\{\(\) => share\(live\)\}>\{t\("Share"\)\}<\/NL\.SmallButton>/);
  // the year as a list is still there, and the answer button is the same one in both
  assert.match(cal, /options=\{\[\{ value: "month", label: t\("Month"\) \}, \{ value: "list", label: t\("List"\) \}\]\}/);
  assert.match(cal, /\{view === "list" && !loading && loadedYear === year \? months\.map\(/);
  assert.equal((cal.match(/right=\{answerButton\(item\)\}/g) || []).length, 2);
  // what the pastors made public shows on its day
  assert.match(cal, /\{dayPastors\.map\(\(e, idx\) => \(/);
});

test("the pastor's week runs Monday to Sunday", () => {
  const src = cut(pastor, "const diaryAddDays =", "const diaryMinutes =").replace("export const diaryWeekOf", "const diaryWeekOf");
  const weekOf = new Function(src + "; return diaryWeekOf;")();
  assert.deepEqual(weekOf("2026-11-24"), ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28", "2026-11-29"]);
  assert.equal(weekOf("2026-11-29")[0], "2026-11-23");
  assert.equal(weekOf("2026-11-30")[0], "2026-11-30");
});

test("a day is laid out by time, free time of an hour or more is said, a cancelled entry leaves no gap", () => {
  const src = cut(pastor, "const diaryMinutes =", "// Testimonies (founder 2026-09-29").replace("export function diaryDayLines", "function diaryDayLines");
  const lines = new Function(src + "; return diaryDayLines;")();
  const out = lines([
    { id: "c", title: "Hospital visit", startTime: "14:00", status: "ACTIVE" },
    { id: "a", title: "Staff prayer", startTime: "09:00", endTime: "09:30", status: "ACTIVE" },
    { id: "b", title: "Counselling", startTime: "10:30", endTime: "11:30", status: "ACTIVE" },
    { id: "x", title: "Radio interview", startTime: "12:00", status: "CANCELLED" },
    { id: "n", title: "Call the bishop", status: "ACTIVE" },
  ]);
  assert.deepEqual(out.map((l) => (l.free ? `free ${l.from}-${l.to}` : l.id)), ["a", "free 09:30-10:30", "b", "free 11:30-14:00", "c", "x", "n"]);
  // 45 minutes open is not said
  assert.deepEqual(lines([{ id: "a", startTime: "09:00", endTime: "09:45", status: "ACTIVE" }, { id: "b", startTime: "10:30", status: "ACTIVE" }]).map((l) => l.id), ["a", "b"]);
});

test("the diary shows the week, the chosen day, and what comes after that week", () => {
  assert.match(pastor, /getPastorDiary\(\{ from: diaryWeekOf\(isoPlusDays\(0\)\)\[0\], to: isoPlusDays\(60\), pastor: profile\?\.id \}\)/);
  assert.match(pastor, /const laterDays = days\.filter\(\(\[day\]\) => day > week\[6\] && day >= todayIso\);/);
  assert.match(pastor, /t\("Free \{from\} to \{to\}", \{ from: line\.from, to: line\.to \}\)/);
  // every entry still opens for editing, private or public said as before
  assert.match(pastor, /status=\{cancelled \? t\("Cancelled"\) : row\.visibility === "PUBLIC" \? t\("Public"\) : t\("Private"\)\}/);
});

test("the new words are in all three languages", () => {
  for (const lang of ["en", "zu", "st"]) {
    const d = JSON.parse(read(`src/i18n/${lang}.json`));
    for (const k of ["Month", "List", "Previous month", "Next month", "Nothing on this day", "Previous week", "Next week", "Free {from} to {to}", "Coming up", "Share"]) assert.ok(d[k], `${lang}: ${k}`);
  }
});
