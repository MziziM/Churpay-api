// Demo: reconciliation matcher on realistic SA bank-statement data.
//   ANTHROPIC_API_KEY=sk-... node scripts/reconciliation-matcher.demo.js
//
// Swap `rows`/`candidates` for live data from /api/admin/statements + /transactions
// to run it against a real church. Nothing here writes — it only prints proposals.

import { matchStatementRows } from '../src/reconciliation-matcher.js';

// Unreconciled statement lines as a SA bank exports them (messy refs, bank prefixes).
const rows = [
  { id: 'r1', date: '2026-06-02', description: 'FNB OB PMT THANDI N',  reference: 'TITHE JUNE',        amount: 1200 },
  { id: 'r2', date: '2026-06-02', description: 'CAPITEC EFT',          reference: 'BLDNG FND SIPHO M',  amount: 5000 },
  { id: 'r3', date: '2026-06-03', description: 'ABSA CASH DEP',        reference: 'SUNDAY OFFERING',     amount: 3150 },
  { id: 'r4', date: '2026-06-03', description: 'NEDBANK PMT',          reference: 'REF 84321',           amount: 800  },
  { id: 'r5', date: '2026-06-04', description: 'WOOLWORTHS SANDTON',   reference: 'CARD PURCHASE',       amount: 430  },
  { id: 'r6', date: '2026-06-04', description: 'EFT GRACE K',          reference: 'MISSIONS RECURRING',  amount: 800  },
];

// Existing Churpay records awaiting a bank match.
const candidates = {
  transactions: [
    { id: 't1', giver: 'Thandi Nkosi',   reference: 'TITHE',    amount: 1200, date: '2026-06-01', fund: 'Tithe' },
    { id: 't2', giver: 'Sipho Mthembu',  reference: 'BUILDING', amount: 5000, date: '2026-06-01', fund: 'Building fund' },
    { id: 't3', giver: 'Grace Khumalo',  reference: 'MISSIONS', amount: 800,  date: '2026-06-01', fund: 'Missions' },
  ],
  cashDeposits: [
    { id: 'c1', label: 'Sunday 1 Jun morning offering', amount: 3150, date: '2026-06-01' },
  ],
  expenses: [
    { id: 'e1', payee: 'Woolworths', amount: 430, date: '2026-06-04', category: 'Catering' },
  ],
};

const ICON = { auto_suggest: '✓', needs_review: '?', no_match: '·' };

(async () => {
  const t0 = Date.now();
  const { matches } = await matchStatementRows({ rows, candidates });
  const byId = Object.fromEntries(rows.map((r) => [r.id, r]));

  console.log('\nReconciliation proposals (Claude suggests — a human confirms):\n');
  for (const m of matches) {
    const row = byId[m.rowId] || {};
    const conf = Math.round((m.confidence || 0) * 100);
    console.log(
      `${ICON[m.decision] || ' '} R${String(row.amount).padStart(5)}  "${row.reference}"`,
    );
    console.log(
      `    → ${m.matchType}${m.matchId ? ` ${m.matchId}` : ''}` +
        `${m.giver ? `  ${m.giver}` : ''}${m.fund ? `  (${m.fund})` : ''}  ` +
        `[${m.decision} ${conf}%]`,
    );
    console.log(`    ${m.reason}\n`);
  }
  console.log(`(${matches.length} rows in ${((Date.now() - t0) / 1000).toFixed(1)}s)`);
})().catch((e) => {
  console.error('Demo failed:', e.message);
  process.exit(1);
});
