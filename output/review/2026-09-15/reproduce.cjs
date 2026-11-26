const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const root = path.resolve(__dirname, '../../..');
const source = fs.readFileSync(path.join(root, 'churpay-api/public/admin/beta-sunset.js'), 'utf8');
const start = source.indexOf('  function reconSummary()');
const end = source.indexOf('  function monthlySeries()', start);
const fixture = { totalsSummary: { currentMonthTotal: 15648 }, statementSummary: { summary: {} } };
const context = { live: () => fixture, first: (xs, fallback = 0) => xs.find(x => x !== null && x !== undefined && x !== '' && Number.isFinite(Number(x))) ?? fallback, pct: (a, b) => b > 0 ? Math.round(a / b * 100) : 0 };
vm.createContext(context);
vm.runInContext(source.slice(start, end), context);
const translation = {};
for (const file of ['CalendarScreen.js', 'HouseholdScreen.js']) {
  const code = fs.readFileSync(path.join(root, 'src/screens', file), 'utf8');
  const keys = [...new Set([...code.matchAll(/\bt\("([^"\n]+)"/g)].map(m => m[1]))];
  translation[file] = {};
  for (const lang of ['en', 'zu', 'st']) {
    const table = JSON.parse(fs.readFileSync(path.join(root, 'src/i18n', lang + '.json'), 'utf8'));
    translation[file][lang] = { literalKeys: keys.length, missing: keys.filter(key => !table[key]).length };
  }
}
console.log(JSON.stringify({ noStatementReconciliation: context.reconSummary(), translation }, null, 2));
