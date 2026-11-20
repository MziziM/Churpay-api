import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

// LOCK 2026-11-11 (founder: "Yes, lock it"): the portals' new look — church admin portal, owner portal, CRM and
// the reps' portal — copied from the demos (portal AW1BooH4eCb3PteUtWSkrC, owner NuveNQ1rWVWwsxCs28VB1F,
// CRM 4kgjZmikr5tbb7EZQYmhEX, reps 9XFzFTgxHucdRsSe2RrR9F). Tag lock-2026-11-11-newlook-portal.
// See CHURPAY_UI_UX_LOCK.md › "Portals, new look". Change any of this only when the founder asks.
const pub = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "public");
const read = (p) => fs.readFileSync(path.join(pub, p), "utf8");
const css = read("admin/beta-sunset.css");
const shell = read("admin/beta-sunset.js");
const crm = read("super/sales-crm.js");

test("the new look's colours and type: paper, ink, Figtree everywhere (no IBM Plex Mono since 2026-11-11)", () => {
  assert.match(css, /--page:#F4F5F3;--card:#FFFFFF;/);
  // founder 2026-11-11: "ibm font i dont think we need it at all" — small labels are Figtree caps
  assert.match(css, /--mono:"Figtree",/);
  assert.doesNotMatch(css, /IBM Plex Mono/);
});

test("every page opens with one header card naming the open page, its pills joined underneath", () => {
  assert.match(shell, /var greetPanel = !IS_ADMIN && cfg\.portal === 'super' && panelName === 'pulse';/);
  assert.match(shell, /var pageHd = IS_ADMIN \? tab !== 'home' : !greetPanel;/);
  assert.match(read("admin/beta-reports.js"), /<div class="greet sun page-hd-card" data-rp-hero>/);
  // the guide boxes stay (founder: "Keep them"), after the pills
  assert.match(read("admin/beta-guide.js"), /function pillsEnd\(panel\)\{/);
});

test("a page's own buttons sit in its header card; the real buttons are pressed, so every action keeps working", () => {
  assert.match(shell, /function dockActions\(\) \{/);
  assert.match(shell, /x\.addEventListener\('click', function \(\) \{ b\.click\(\); \}\)/);
  assert.match(css, /\.hd-docked\{display:none!important\}/);
});

test("church portal Home: the demo's five cards", () => {
  assert.match(shell, /var HOME_DEFAULT = \['sunday', 'awaiting', 'close', 'performance', 'life'\];/);
});

test("owner portal: figures first, one card or table — no summary cards repeating other pills", () => {
  assert.match(read("super/super-sunset.js"), /function churchesOverview\(\) \{\s*\/\/[^\n]*\n\s*return '';/);
  assert.match(read("super/today.js"), /make\('span','today-btn','Open'\)/);
  assert.doesNotMatch(read("super/company.js"), /overviewBlocks/);
  const team = read("super/team-pay.js");
  assert.match(team, /teamCard\.appendChild\(make\('h3','',split\?'Team':'Your team'\)\)/);
  assert.doesNotMatch(team, /LockUI\.card\('Needs you'/);
});

test("CRM and the reps' pipeline: views under the header, Add a church on it, the rest behind More tools", () => {
  assert.match(crm, /tabs\.classList\.add\('crm-views-bar'\);/);
  assert.match(crm, /addBtn\.appendChild\(document\.createTextNode\('Add a church'\)\);/);
  assert.match(crm, /toolsBtn\.textContent='More tools';/);
});

test("the pipeline is the demos' table, with Call, WhatsApp and Done kept on every row", () => {
  assert.match(crm, /\['Church','Stage','Next step','When',''\]/);
  assert.match(crm, /var STAGE_WORD=\{NEW:'New',CONTACTED:'Contacted',DEMO:'Demo',ONBOARDING:'Signing up',TRIAL:'On trial',WON:'Paying',LOST:'Lost'\};/);
  const row = crm.slice(crm.indexOf("function agendaRow(l, g){"), crm.indexOf("var repCount=0;"));
  assert.match(row, /r\.appendChild\(timeNode\(l,g\)\);\s*r\.appendChild\(rowButtons\(l\)\);/);
  const btns = crm.slice(crm.indexOf("function rowButtons(l){"), crm.indexOf("function rowButtons(l){") + 2500);
  assert.match(btns, /'tel:'/);
  assert.match(btns, /openMessagePicker\(state,l,'WHATSAPP'/);
  // the row's Done button itself (its outcomes are buttons since 2026-11-16, no longer a drop-down labelled 'Done')
  assert.match(btns, /createTextNode\(' Done'\)\); d\.addEventListener\('click',function\(\)\{ markDone\(l\); \}\)/);
  assert.match(css, /grid-template-columns:minmax\(0,1\.7fr\) 100px minmax\(0,1\.6fr\) 110px 190px!important/);
  // phones: the row stacks and the page never scrolls sideways
  assert.match(read("super/sales-crm.css"), /grid-template-areas:"who time" "stage stage" "step step" "btns btns"/);
  assert.match(css, /\.sales-crm-score-grid>section\.card\{min-width:0;overflow-x:auto\}/);
});

test("reps' portal rail: Search and Alerts, Ask AI only when CHUR AI is on", () => {
  assert.match(read("super/sales-beta.html"), /body:not\(:has\(\[data-crm="ask"\]:not\(\[hidden\]\)\)\) \.rail \[data-rail="ai"\]\{display:none\}/);
  assert.match(shell, /if \(cfg\.portal === 'sales' && \(k === 'search' \|\| k === 'bell' \|\| k === 'ai'\)\)/);
});

test("no explanation lines under card titles or on Pulse's Today rows: only lines with a figure stay (founder 2026-11-11)", () => {
  const kit = read("admin/beta-sunset.js");
  assert.match(kit, /var SEL = '\.card > \.sub, \.card > h3 \+ p\.sub, \.page-subhead > p, \.inline-action-card > h4 \+ p';/);
  assert.match(kit, /var explain = !\/\\d\/\.test\(el\.textContent \|\| ''\);/);
  assert.match(css, /\.card > \.sub\.sub-explain,\.card > h3 \+ p\.sub\.sub-explain,\.page-subhead > p\.sub-explain,\.inline-action-card > h4 \+ p\.sub-explain\{display:none!important\}/);
  const today = fs.readFileSync(path.join(pub, "..", "src", "routes.super-today.js"), "utf8");
  assert.match(today, /detail: \/\\d\/\.test\(String\(detail \|\| ""\)\) \? detail : ""/);
});

test("every portal table is the demos' table: one box, grey caps headings, hairline rows, status words, pill buttons", () => {
  const block = css.slice(css.indexOf("/* ===== Tables as the portal and owner demos"));
  assert.ok(block.length > 2000);
  assert.match(block, /:is\(\.panel\.has-sunset,\.beta-full-panel,body\) \.page-table-wrap\.beta-app-list\{[^}]*overflow-x:auto!important;[^}]*border:1px solid var\(--line\)!important;border-radius:22px!important/);
  assert.match(block, /th, table\.tbl th, table\.opt-tbl th, table\.fin-pnl th, \.sales-crm-modal \.tbl th\{font:400 11\.5px [^}]*text-transform:uppercase!important/);
  assert.match(block, /\.beta-app-list thead\{display:table-header-group!important\}/);
  assert.match(block, /\.beta-row-status::before,[^{]*\{content:none!important;display:none!important\}/);
  assert.match(block, /\.page-table-actions\.beta-row-actions \.btn\.beta-row-primary,[^{]*\{background:var\(--ink\)!important;color:#fff!important/);
});

test("Finance › Transactions is the portal demo's page: chips, round search and pickers, the demo's columns, Refund kept", () => {
  const app = read("admin/beta-app.js");
  assert.match(app, /var TX_CHANNELS = \[\['', 'All'\], \['app', 'App'\], \['web', 'Giving link'\], \['card_machine', 'Card machine'\], \['cash', 'Cash'\], \['manual', 'Manual'\]\];/);
  assert.match(app, /\{label:'When', render:/);
  assert.match(app, /\{label:'Member', render:function\(row\)\{ return two\(payerName\(row\), row\.reference \|\| row\.providerPaymentId \|\| ''\); \}\}/);
  assert.match(app, /\{label:'', render:transactionExplorerActions\}/);
  assert.match(app, /channel:String\(state\.channel \|\| ''\)\.trim\(\),/);
  assert.match(app, /function appendTransactionExplorerFoot\(card, rows\)\{/);
  assert.doesNotMatch(app, /'Transaction filters'/);
});

test("church portal: a page's buttons sit on its header card (the rest under More); empty titled sections stay hidden", () => {
  const kit = read("admin/beta-sunset.js");
  assert.doesNotMatch(kit, /function dockActions\(\) \{\n    if \(IS_ADMIN\) return;/);
  assert.match(kit, /var rowA = \$\$\('\.section-page-generated > \.card > \.page-actions:not\(\.directory-pager\):not\(\.beta-table-foot\)', panel\)/);
  assert.match(kit, /mBtn\.textContent = 'More';/);
  assert.match(css, /\.page-subhead \+ \.page-table-wrap:has\(tbody tr\.is-empty:only-child\)/);
});

test("People: the demo's wide round search on Members and Visitors, the pager stays out of the header buttons", () => {
  assert.match(css, /form\.drawer-form\.directory-search:not\(#_\) label > input\[type="search"\]\{border:0!important/);
  assert.match(read("admin/beta-sunset.js"), /\.page-actions:not\(\.directory-pager\):not\(\.beta-table-foot\)/);
  assert.match(read("admin/beta-app.js"), /appendPageSubhead\(card, 'First-time visitors to follow up', ''\);/);
});

test("tables never scroll sideways: they fit their box and long text wraps (founder 2026-11-11)", () => {
  assert.match(css, /:is\(\.panel\.has-sunset,\.beta-full-panel,body\) \.page-table-wrap\.beta-app-list\{overflow:visible!important\}/);
  assert.match(css, /\.sales-crm-modal \.tbl\{min-width:0!important\}/);
  assert.match(css, /\.beta-app-list tbody td\{white-space:normal!important;overflow-wrap:anywhere\}/);
  assert.match(read("admin/beta-app.js"), /donors = donors\.slice\(\)\.sort\(/);
});

test("tables show ten rows as standard, and people show initials (or their photo), not drawn faces", () => {
  const tables = read("admin/beta-tables.js");
  assert.match(tables, /localStorage\.getItem\('churpay\.beta\.pageSize\.v2'\)\); return BETA_PAGE_SIZES\.indexOf\(v\) >= 0 \? v : 10; \}catch\(_err\)\{ return 10; \}/);
  const app = read("admin/beta-app.js");
  assert.match(app, /var av=make\('span','av ini'\);/);
  assert.doesNotMatch(app, /make\('span','av ill'\)/);
  assert.match(read("super/lock-ui.js"), /function avatar\(name\)\{ var av=make\('span','av ini'\);/);
  assert.match(css, /\.av\.ini,\.beta-person \.av\.ini\{/);
});

test("nothing sits awkwardly: empty rows are plain rows, a lone page button is a round button (founder 2026-11-11)", () => {
  assert.match(css, /\.rows > div\.quiet\{box-shadow:none!important;border-radius:0!important\}/);
  assert.match(css, /\.panel\.has-sunset \.section-page-generated > \.card > button\.btn\{align-self:flex-start!important;width:auto!important;/);
});

test("owner portal: a page with more than three buttons keeps two on its header card and the rest under More", () => {
  const kit = read("admin/beta-sunset.js");
  assert.doesNotMatch(kit, /if \(!btns\.length \|\| btns\.length > 3\)/);
  assert.match(kit, /var shownO = btns\.length > 3 \? mainO\.slice\(0, 2\) : btns;/);
  assert.match(kit, /mBtnO\.textContent = 'More';/);
});

test("owner CRM: the reps table sits inside its card's padding (founder 2026-11-12: 'table is cramped')", () => {
  assert.match(css, /\.crm-reps\{margin-top:16px;padding:8px 22px!important;overflow:hidden\}/);
  assert.doesNotMatch(css, /\.crm-reps\{margin-top:16px;padding:0!important/);
});

test("table rows never get the old narrow-screen box (border, shadow) now tables stay tables at every width", () => {
  assert.match(css, /\.beta-app-list tbody tr,table\.tbl tbody tr\{border:0!important;border-radius:0!important;box-shadow:none!important;padding:0!important;background:transparent!important\}/);
});

test("row pills drawn as links have no underline", () => {
  assert.match(css, /a\.rowbtn,a\.rowbtn:hover,a\.rowbtn:focus\{text-decoration:none!important\}/);
});

test("Pulse Today: no 'To do' on every line, Open at the row's edge, corner chip label upright (founder 2026-11-12)", () => {
  const today = read("super/today.js");
  assert.doesNotMatch(today, /it\.tone==='late'\?'Late':'To do'/);
  assert.match(today, /if\(it\.tone==='late'\) sm\.appendChild\(make\('em','','Late'\)\)/);
  assert.match(css, /\.today-card \.today-row\{grid-template-columns:44px minmax\(0,1fr\) auto!important\}/);
  assert.match(css, /\.card \.ic \.ic-go \.ic-t\{font-style:normal/);
});

test("Pulse Today is compact: five lines, See all chip, tight rows (founder 2026-11-12)", () => {
  const today = read("super/today.js");
  assert.match(today, /var SHOWN=5, expanded=false;/);
  assert.match(today, /if\(!expanded&&idx>=SHOWN\) row\.hidden=true;/);
  assert.match(today, /'See all '\+items\.length/);
  assert.match(css, /\.today-card \.today-row\[hidden\]\{display:none!important\}/);
});

test("owner side: one set of buttons and one table (founder 2026-11-12: buttons and tables still old)", () => {
  assert.match(shell, /document\.documentElement\.classList\.add\(IS_ADMIN \? 'portal-church' : 'portal-staff'\)/);
  // row buttons = the row pill; the main one ink, delete red, and those win over the row pill
  assert.match(css, /html\.portal-staff \.panel \.rowbtn,\nhtml\.portal-staff \.today-row \.today-btn\{height:32px!important;/);
  assert.doesNotMatch(css, /\.row-acts > button:not\(\[class\]\):first-child:not\(#_\)/, "no black first button in every row");
  assert.match(css, /html\.portal-staff \.panel \.rowbtn\.solid:not\(#_\),/);
  assert.match(css, /:is\(button,a\.btn\)\.rp-txt > i\{display:none!important\}/);
  assert.match(shell, /rb\[j\]\.classList\.add\('rp-txt'\)/);
  assert.match(css, /:is\(button,a\.btn\)\.danger:not\(#_\)\{background:var\(--card,#fff\)!important;color:#B3261E!important/);
  // page buttons 40px; pagers 32px including Money's preview pager
  assert.match(css, /\{height:40px!important;min-height:0!important;padding:0 18px!important;border-radius:999px!important;border:1px solid var\(--line\)!important/);
  assert.match(css, /:is\(\.directory-pager,\.beta-table-foot,\.pager,\.preview-pager\) :is\(button,\.btn\):not\(#_\)\{height:32px!important/);
  // the old LockUI table is the demo table
  assert.match(css, /html\.portal-staff \.panel\.has-sunset \.lock \.beta-app-list thead th\{font:400 11\.5px[^}]*text-transform:uppercase!important/);
  assert.match(css, /html\.portal-staff \.panel\.has-sunset \.lock \.beta-app-list table\{border-collapse:collapse!important;border-spacing:0!important\}/);
});

test("owner graphs: one look — Figtree with a fallback, chart tokens, one bar track (founder 2026-11-12)", () => {
  const fin = read("super/finance.js"), cg = read("super/card-giving.js"), bd = read("super/board.js");
  for (const js of [fin, cg, bd]) assert.match(js, /document\.fonts\.ready\.then/);
  assert.match(fin, /family:"Figtree, -apple-system, system-ui, sans-serif"/);
  assert.doesNotMatch(fin, /font:\{family:'Figtree'\}/, "no Figtree without a fallback (drew in a serif)");
  assert.doesNotMatch(cg, /#1D9E75/); assert.doesNotMatch(bd, /#1D9E75/);
  assert.match(cg, /tok\('--chart-data-mid','#9ED9CF'\)/);
  assert.match(bd, /g\.fillText\('R0',pad,y\(0\)-5\)/);
  assert.match(css, /html\.portal-staff \.panel \.hb-t\{height:10px!important;border-radius:999px!important;background:var\(--chart-fill,#F0F2F0\)!important\}/);
  assert.match(css, /html\.portal-staff \.panel \.crm-funnel i\{height:10px!important/);
});

test("owner page buttons are words only, as the header card's (founder 2026-11-12)", () => {
  assert.match(shell, /\.panel \.btn:not\(\.rp-txt\):not\(\.chip\):not\(\.page-pill\):not\(\.ic-go\)/);
  assert.match(css, /html\.portal-staff \.panel \.btn\.rp-txt > i\{display:none!important\}/);
});

test("round icon buttons keep their mark (hidden labels do not count as words)", () => {
  assert.match(shell, /!rb\[j\]\.classList\.contains\('sales-crm-ic'\) && seen\(rb\[j\]\)/);
  assert.match(css, /html\.portal-staff \.panel \.sales-crm-ic > i\{display:inline-block!important/);
});

test("CRM tool windows with tables and lists open wide; forms stay 560 (founder 2026-11-12)", () => {
  const crm = read("super/sales-crm.js"), forms = fs.readFileSync(path.join(pub, "assets/newlook/forms.css"), "utf8");
  assert.match(crm, /var WIDE_PANELS=\/\^\(Sales team\|Pipeline report\|Lead health\|Coaching\|Team activity\|My history\|Plan visits\|Find churches\|Notifications\|Templates\|Sales presentation\)\$/);
  assert.match(crm, /if\(WIDE_PANELS\.test\(String\(titleText\|\|''\)\)\) panel\.classList\.add\('sales-crm-wide'\);/);
  assert.match(forms, /\.sales-crm-wide:not\(\.team-pay-viewer\):not\(\.ticket-sheet\)\{max-width:min\(1280px,calc\(100vw - 32px\)\)!important\}/);
  assert.match(forms, /max-width:1080px!important;max-height/, "forms keep the 1080px card (founder 2026-11-20: all modals wide; 760px since 2026-11-16)");
});

test("CRM data windows inside in the new look: paper ground, white hairline cards, no box in a box, pills, tiles, bars", () => {
  const forms = fs.readFileSync(path.join(pub, "assets/newlook/forms.css"), "utf8");
  assert.match(forms, /body \.beta-modal\.beta-form-modal\.sales-crm-wide \.sales-crm-modal-body\{background:var\(--paper,#F4F5F3\)!important;padding:16px 20px 20px!important;/);
  assert.match(forms, /\.sales-crm-wide \.sales-crm-modal-body :is\(\.card,\.inline-action-card,\.lock-card\)\{background:var\(--card,#fff\)!important;border:1px solid var\(--line,#E1E4E1\)!important;border-radius:22px!important/);
  assert.match(forms, /\.sales-crm-wide \.sales-crm-modal-body \.page-table-wrap\.beta-app-list\{border:0!important/);
  assert.match(forms, /body \.beta-modal\.sales-crm-wide \.page-pill\.on\{background:var\(--action,#121514\)!important/);
  assert.match(forms, /body \.beta-modal\.sales-crm-wide \.sales-crm-rbar \.fill\{border-radius:999px!important;background:var\(--chart-data-mid,#9ED9CF\)!important\}/);
});

test("on the owner side a hidden button stays hidden whatever the button rules say", () => {
  assert.match(css, /html\.portal-staff \.panel \[hidden\]:not\(#_\),html\.portal-staff \.beta-modal \[hidden\]:not\(#_\),html\.portal-staff \.today-row \[hidden\]:not\(#_\)\{display:none!important\}/);
});

test("CRM Notifications in the new look: one white card, rows on hairlines, Mark all read on a short line", () => {
  const forms = fs.readFileSync(path.join(pub, "assets/newlook/forms.css"), "utf8");
  assert.match(forms, /\.sales-crm-wide \.sales-crm-modal-body > :is\(section\.card,\.card\):not\(#_\)\{background:var\(--card,#fff\)!important;border:1px solid var\(--line,#E1E4E1\)!important/);
  assert.match(forms, /\.sales-crm-wide \.sales-crm-modal-body > \.card > \.rows > div:not\(#_\)\{background:transparent!important;border:0!important;border-top:1px solid/);
  assert.match(forms, /\.sales-crm-wide \.sales-crm-modal-body > \.sales-crm-head:not\(#_\)\{padding:0!important/);
});
