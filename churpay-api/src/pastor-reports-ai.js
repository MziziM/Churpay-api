// CHUR AI reads the Reports (founder 2026-10-21: "allow ai do report analysis on reports"). It is given the report's
// figures as labelled lines, only the sections the person may open, and never a person's name: what it writes can
// only come from numbers the reader can already see. Its reading is kept per church, period and view, so opening it
// again costs nothing from the church's monthly CHUR AI allowance; "Read again" writes it fresh.

const r0 = (v) => Math.round(Number(v || 0));
const rand = (v) => `R${r0(v).toLocaleString("en-ZA").replace(/[,\s ]/g, " ")}`;
const pc = (v) => (v == null ? "no figure" : `${v > 0 ? "+" : ""}${String(v).replace(".", ",")}%`);
const clean = (v, max = 80) => String(v == null ? "" : v).replace(/[\u0000-\u001f]/g, " ").trim().slice(0, max);
const METHOD = { app: "the app", web: "card on the web", cash: "cash", eft: "EFT", qr: "QR at the door", office: "recorded by the office" };

/** The report as plain labelled facts. No names of people: the quiet-givers and missed-Sundays lists go in as counts. */
export function reportFacts(report) {
  const L = [];
  const P = report.period || {};
  L.push(`Period: ${P.from} to ${P.to}. The church's financial year started ${P.fyFrom}.`);
  const g = report.giving;
  if (g) {
    L.push(`Giving in the period: ${rand(g.total)} from ${g.gifts} gifts by ${g.givers} givers; the same dates last year: ${rand(g.lastYear)} (change ${pc(g.change)}). Average gift ${rand(g.averageGift)}.`);
    L.push(`Giving this financial year so far: ${rand(g.financialYear)}.`);
    if (g.firstTimeGivers != null) L.push(`First-time givers in the period: ${g.firstTimeGivers}. People with an active monthly gift: ${g.recurringGivers}.`);
    for (const m of g.months || []) L.push(`Giving in ${m.month}: ${rand(m.total)} (same month last year ${rand(m.lastYear)}${m.digitalShare != null ? `; ${m.digitalShare}% given digitally` : ""}).`);
    for (const f of g.byFund || []) L.push(`Fund "${clean(f.name)}" in the period: ${rand(f.total)} from ${f.gifts} gifts.`);
    for (const f of g.byMethod || []) L.push(`Given by ${METHOD[f.method] || clean(f.method)} in the period: ${rand(f.total)} (${f.gifts} gifts).`);
    for (const f of g.funds || []) L.push(`Monthly target for fund "${clean(f.name)}": ${rand(f.target)}; raised this month ${rand(f.raised)}.`);
    for (const p of g.projects || []) L.push(`Project "${clean(p.name)}": target ${rand(p.target)}, raised ${rand(p.raised)}${p.ends ? `, ends ${p.ends}` : ""}.`);
    if (g.pledges?.count) L.push(`Active pledges: ${g.pledges.people} people pledged ${rand(g.pledges.pledged)}; paid so far ${rand(g.pledges.paid)}.`);
  }
  if (report.quietGivers) L.push(`Regular givers (gave in 3 or more months of the past year) with no gift in the last 60 days: ${report.quietGivers.length}, together about ${rand(report.quietGivers.reduce((a, x) => a + x.monthly, 0))} a month before.`);
  const f = report.finance;
  if (f) {
    for (const m of f.months || []) L.push(`Money in ${m.month}: income ${rand(m.income)}, expenses ${rand(m.expenses)}, surplus ${rand(m.surplus)}.`);
    if (f.reserves) L.push(`Bank balance ${rand(f.reserves.balance)} on ${f.reserves.asOf}, about ${String(f.reserves.months).replace(".", ",")} months of average monthly costs (${rand(f.reserves.monthlyCosts)}).`);
    else L.push("No bank statement imported, so the bank balance is not known.");
    if (f.bankInbox) L.push(`Bank statement lines waiting to be matched: ${f.bankInbox}.`);
    for (const b of f.budget?.lines || []) L.push(`Budget "${clean(b.category)}": year budget ${rand(b.budget)}, budget to date ${rand(b.toDate)}, spent ${rand(b.spent)}${b.used != null ? ` (${b.used}% of the budget to date)` : ""}.`);
  }
  const p = report.people;
  if (p) {
    L.push(`People on the church's list: ${p.everyone} (members ${p.members}, visitors ${p.visitors}); new in the period: ${p.new}; households: ${p.households}.`);
    for (const m of p.months || []) L.push(`People in ${m.month}: ${m.everyone} on the list, ${m.joined} joined, ${m.left} left or were removed.`);
    if (p.ages) L.push(`Ages (${p.withBirthday} with a date of birth): ${p.ages.map((a) => `${a.label} ${a.count}`).join(", ")}. Women ${p.women}, men ${p.men}. Families with children: ${p.families}.`);
    if (p.funnel) L.push(`First-time visitors from ${p.funnel.from} to ${p.funnel.to}: ${p.funnel.came}; came back ${p.funnel.back}; of those, joined a group ${p.funnel.grouped}; of those, became members ${p.funnel.joined}.`);
    if (p.moments) L.push(`In the period: ${p.moments.decisions} decisions for Christ (${p.moments.decisionsOpen} still waiting for follow-up), ${p.moments.testimonies} testimonies (${p.moments.testimoniesShared} in a service), ${p.moments.prayers} prayer requests (${p.moments.prayed} prayed for or closed).`);
  }
  const s = report.services;
  if (s) {
    (s.weeks || []).forEach((w, i) => { if (s.inPerson?.[i]) L.push(`Week of ${w}: ${s.inPerson[i]} in person${s.firstTimers?.[i] ? `, ${s.firstTimers[i]} first-timers` : ""}.`); });
    L.push(`Average in person a Sunday over 12 weeks: ${s.average} (change on the 12 weeks before ${pc(s.change)}); online average ${s.onlineAverage}.`);
    if (s.lastSunday) {
      const d = s.lastSunday;
      L.push(!d.inPerson && d.online ? `The last service day, ${d.date}, was an online service only: ${d.online} online. (In-person attendance is in the weekly figures above.)`
        : `Last service day ${d.date}: ${d.inPerson} in person, ${d.online} online, ${d.children} children, ${d.firstTimers} first-timers.`);
    }
    for (const a of s.apologies || []) L.push(`Apologies for missing a service, reason "${clean(a.reason, 40)}": ${a.count}.`);
    if (s.checkingIn && s.missed) L.push(`People who came most weeks but missed the last four Sundays: ${s.missed.length} (${s.missed.filter((x) => x.inGroup).length} of them in a group).`);
    if (s.checkingIn === false) L.push("The church has not recorded individual check-ins in most recent weeks, so who missed Sundays is not known.");
  }
  const mi = report.ministry;
  if (mi) {
    for (const g2 of mi.groups || []) L.push(`Group "${clean(g2.name)}": ${g2.members} members, ${g2.meetings} meetings in 8 weeks, attendance ${g2.rate == null ? "not marked" : `${g2.rate}%`}, trend ${g2.trend}.`);
    for (const c of mi.connected || []) if (c.share != null) L.push(`Connected (Sunday regulars also in a group or serving) to ${c.month}: ${c.share}% of ${c.regulars} regulars.`);
    if (mi.volunteers) L.push(`Volunteers in the period: ${mi.volunteers.serving} serving; asked ${mi.volunteers.asked} times, said yes ${mi.volunteers.yes}, said no ${mi.volunteers.no}; served every service day: ${mi.volunteers.everyWeek}.`);
  }
  return `FIGURES (the only facts you may use):\n- ${L.join("\n- ")}`;
}

export const READ_INSTRUCTIONS = `You read a church's reports for its pastor and leadership in South Africa.
Use ONLY the figures given; never invent or estimate a number and never name a person. You may subtract or compare
two figures that are given (say which ones).
Plain, warm, clear South African English for church leaders who are not accountants. Rands as given (e.g. R148 600).
Say what changed and why it matters for the church; connect giving, attendance, people and serving where the figures allow.
Write exactly three sections, each starting with its heading on its own line:
## What the numbers say
Three or four sentences: the main trends in the period, with the figures.
## Worth a look
Two to five short lines starting with "- ": things to check or act on, each with its figure.
## Next steps
Two to four short lines starting with "- ": practical pastoral or admin steps (who to call, what to plan, what to tidy up).
Observations only; no accounting, tax, legal or investment advice. No other text before, between or after the sections.`;

export const ASK_INSTRUCTIONS = `You answer a church leader's question about their church's reports in South Africa.
Use ONLY the figures given; never invent or estimate a number and never name a person. You may subtract or compare
two figures that are given; when "behind" or "most" could mean rands or a percentage, give both.
Answer in at most 120 words of plain, warm English. If the figures do not answer the question, say so and say which part
of Reports (Pastor's view, Giving, Finance, People, Services, Groups and serving) or which records would show it.
No accounting, tax, legal or investment advice.`;

/** Which view the reading belongs to: the sections the reader may open, so finance and the pastor keep their own. */
export const readingScope = (access) => [...(access?.sections || [])].sort().join(",") || "none";
