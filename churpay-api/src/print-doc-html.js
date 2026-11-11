// The new look for the print pages that use the card layout (giving statement, month-end summary):
// founder 2026-11-11 "reports and payslips tickets take this ui/ux". Same class names as before, so the
// markup and every figure stay; only the look changes: paper and ink, hairlines, IBM Plex Mono labels,
// status as a word (no coloured pills), no warm art colours.
export const PRINT_SHEET_CSS = `
@import url("https://fonts.googleapis.com/css2?family=Figtree:wght@300;400;500;600&family=IBM+Plex+Mono:wght@400;500&display=swap");
:root{--page:#F4F5F3;--card:#FFFFFF;--line:#E1E4E1;--ink:#121514;--muted:#5B6360;--faint:#8A918E;--tint:#F0F2F0;--teal:#09A895;--teal-ink:#067A6C;--teal-pale:#E3F4F1;--mono:"IBM Plex Mono",ui-monospace,Menlo,Consolas,monospace;--r:16px;color-scheme:light}
*{box-sizing:border-box;-webkit-print-color-adjust:exact;print-color-adjust:exact}
html,body{margin:0;background:var(--page);color:var(--ink);font-family:"Figtree",system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-size:13px;line-height:1.45;-webkit-font-smoothing:antialiased}
b,strong,h1,h2,h3{font-weight:500}
.num{font-variant-numeric:tabular-nums}
.sheet{max-width:960px;margin:0 auto;padding:22px 20px 36px;display:grid;gap:14px}
.sheet>*{min-width:0}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--r);padding:18px 20px}
.hd{display:flex;align-items:center;justify-content:space-between;gap:16px;border-bottom:1.5px solid var(--ink);border-radius:var(--r) var(--r) 0 0}
.hd .who{display:flex;align-items:center;gap:12px;min-width:0}
.hd .logo{width:42px;height:42px;border-radius:50%;object-fit:cover;background:var(--teal-pale);flex:none;display:block}
.hd .logo.letter{display:grid;place-items:center;background:var(--teal-pale);color:var(--teal-ink);font:500 14px var(--mono)}
.hd h1{margin:0;font-size:19px;font-weight:600;letter-spacing:-.02em;line-height:1.2}
.hd .sub{margin:3px 0 0;font:11px var(--mono);letter-spacing:.06em;text-transform:uppercase;color:var(--muted)}
.hd .brand{text-align:right;flex:none}
.hd .brand img{height:20px;width:auto;display:block;margin-left:auto}
.hd .brand span{display:block;margin-top:6px;font:10.5px var(--mono);color:var(--faint)}
.hero{display:grid;grid-template-columns:1.1fr 2fr;gap:20px;align-items:end}
.hero .lead span{font-size:12px;color:var(--muted)}
.hero .lead b{display:block;font-size:42px;font-weight:300;letter-spacing:-.04em;line-height:1;margin-top:6px}
.hero .lead small{display:block;margin-top:8px;font-size:11.5px;color:var(--muted)}
.two-num{display:grid;grid-template-columns:repeat(4,1fr);gap:0;border:1px solid var(--line);border-radius:10px;overflow:hidden}
.two-num div{padding:10px 12px;background:none;border-right:1px solid var(--line)}
.two-num div:last-child{border-right:0}
.card:not(.hero) .two-num{margin-top:12px}
.card:not(.hero) .two-num div{background:none}
.two-num span{display:block;font:9.5px var(--mono);letter-spacing:.08em;text-transform:uppercase;color:var(--muted)}
.two-num b{display:block;font-size:15px;margin-top:3px}
.two-num b.neg{color:var(--ink);font-weight:600}
.card h3{margin:0;font-size:14px;font-weight:600;letter-spacing:-.01em}
.card .desc{margin:2px 0 0;font-size:12px;color:var(--muted)}
.ai p{margin:8px 0 0;font-size:13px;max-width:72ch}
.ai ul{margin:8px 0 0;padding-left:18px}
.ai li{margin:4px 0;font-size:13px;max-width:72ch}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.tbl{margin-top:12px;overflow-x:auto}
table{width:100%;border-collapse:collapse}
td.nowrap{white-space:nowrap}
th{font:9.5px var(--mono);letter-spacing:.08em;text-transform:uppercase;color:var(--muted);text-align:left;padding:0 8px 7px 0;border-bottom:1.5px solid var(--ink);white-space:nowrap;font-weight:400}
td{font-size:12px;padding:7px 8px 7px 0;border-bottom:1px solid var(--line);vertical-align:top;overflow-wrap:anywhere}
tr:last-child td{border-bottom:0}
th.num,td.num{text-align:right;padding-left:10px;white-space:nowrap}
th:last-child,td:last-child{padding-right:0}
td.strong{font-weight:500}
td.empty{color:var(--faint);padding:14px 0}
/* status is a word: grey when fine, ink when someone must act */
.pill{display:inline;padding:0;border-radius:0;background:none;font-size:11.5px;font-weight:500;color:var(--muted);white-space:nowrap}
.pill.ok{background:none;color:var(--muted)}
.pill.warn{background:none;color:var(--ink);font-weight:600}
.note{margin:4px 0 0;font-size:11.5px;color:var(--muted);background:var(--tint);border-radius:10px;padding:11px 14px}
.ft{display:flex;justify-content:space-between;gap:12px;font-size:10.5px;color:var(--faint);padding:8px 2px 0;border-top:1px solid var(--line)}
@media (max-width:640px){.hero,.grid2{grid-template-columns:1fr}.two-num{grid-template-columns:1fr 1fr}.two-num div:nth-child(2){border-right:0}.two-num div:nth-child(-n+2){border-bottom:1px solid var(--line)}.hd{flex-direction:column;align-items:flex-start}.hd .brand{text-align:left}.hd .brand img{margin-left:0}}
@media print{@page{size:A4;margin:12mm}html,body{background:#fff}.sheet{max-width:none;padding:0;gap:10px}.card{break-inside:avoid;padding:14px 16px}.tbl{overflow:visible}.ft{break-inside:avoid}}
`;
