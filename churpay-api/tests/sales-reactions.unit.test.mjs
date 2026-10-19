import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// founder 2026-10-19: 'lets add reactions in crm' → on calls, visits and demos; 👍 🔥 🙏 👏 💪
test("reactions: five, on calls, WhatsApps, visits and demos, toggled, the rep told", async () => {
  const team0 = await readFile(new URL("../src/sales-team-activity.js", import.meta.url), "utf8");
  assert.match(team0, /export const REACTION_EMOJI = \["👍", "🔥", "🙏", "👏", "💪"\];/);
  const mig = await readFile(new URL("../migrations/20261019_1100__sales_activity_reactions.sql", import.meta.url), "utf8");
  assert.match(mig, /unique \(activity_id, email, emoji\)/);
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = src.slice(src.indexOf('"/sales/activities/:activityId/reactions"'), src.indexOf("async function loadOwnActivity"));
  assert.match(route, /requireSales/);
  assert.match(route, /and \$\{scope\(req, params\)\}/, "a rep reacts only on their own churches");
  assert.match(src, /const REACTABLE = \["CALL", "WHATSAPP", "VISIT", "DEMO", "NOTE"\]/, "a comment on the church is a NOTE entry");
  assert.match(route, /delete from sales_activity_reactions where activity_id = \$1 and lower\(email\) = \$2 and emoji = \$3/, "tapping again takes it off");
  assert.match(route, /kind: "REACTION"/);
  assert.match(src, /\$\{REACTIONS_JSON\} as reactions/, "the timeline carries them");
  const team = await readFile(new URL("../src/sales-team-activity.js", import.meta.url), "utf8");
  assert.match(team, /\$\{REACTIONS_JSON\} as reactions/, "Team activity carries them");
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /var rb=reactionBar\(a, me\)/);
  assert.match(ui, /var rbar=reactionBar\(/);
});

test("reactions on replies under an entry (founder 2026-10-19: 'add them in comments too')", async () => {
  const src = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  const route = src.slice(src.indexOf('"/sales/activity-comments/:commentId/reactions"'), src.indexOf("async function loadOwnActivity"));
  assert.match(route, /requireSales/);
  assert.match(route, /where c\.id = \$1 and \$\{scope\(req, params\)\}/, "a rep reacts only on their own churches");
  assert.match(route, /delete from sales_comment_reactions where comment_id = \$1 and lower\(email\) = \$2 and emoji = \$3/);
  assert.match(src, /'reactions', coalesce\(\(select json_agg/, "each comment carries its reactions");
  const ui = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(ui, /reactionBar\(\{id:c\.id,reactions:c\.reactions\|\|\[\]\}, me, '\/activity-comments\/'\+c\.id\+'\/reactions'\)/);
});

test("WhatsApp template values are text: the giving receipt's amount is 'R100.00', never a number (2026-10-19)", async () => {
  const del = await readFile(new URL("../src/whatsapp-delivery.js", import.meta.url), "utf8");
  assert.match(del, /typeof raw === "number" \|\| .* \? formatMoney\(raw\)/);
  const tw = await readFile(new URL("../src/messaging-twilio.js", import.meta.url), "utf8");
  assert.match(tw, /\.map\(\(key\) => \[key, String\(vars\[key\] \?\? ""\)\.trim\(\)\]\)/);
});
