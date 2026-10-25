// #NeverMiss church kit for one church: the A5 poster (HTML + PDF), the square post (PNG) and the kit texts.
// Usage: node brand/documents/nevermiss-kit.mjs CODE "Church name"   (run python3 brand/documents/build.py first)
// Without a CODE it makes the Demo Church sample. Output: brand/documents/dist/nevermiss-kit/<code>/
import { createRequire } from "module";
import fs from "fs";
import path from "path";
import { open } from "../../presentations/sales-features-2026-09-23/build/cdp.mjs";
const require = createRequire("/Users/mzizimzwakhe/Documents/Churpay-demo/node_modules/");
const QRCode = require("qrcode");

const here = path.dirname(new URL(import.meta.url).pathname);
const [code = "", name = "Demo Church"] = process.argv.slice(2);
const link = code ? `churpay.com/app?church=${encodeURIComponent(code)}` : "churpay.com/app";
const out = path.join(here, "dist/nevermiss-kit", (code || "sample").toLowerCase());
fs.mkdirSync(out, { recursive: true });

const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
const qr = await QRCode.toString(`https://${link}`, { type: "svg", margin: 0, errorCorrectionLevel: "M", color: { dark: "#141B22", light: "#FFFFFF" } });
const tpl = fs.readFileSync(path.join(here, "dist/nevermiss-poster.html"), "utf8");
const fill = (format) => tpl.replaceAll("{{CHURCH_NAME}}", esc(name)).replaceAll("{{CHURCH_LINK}}", esc(link)).replace("{{CHURCH_QR}}", qr).replace("{{FORMAT}}", format);
fs.writeFileSync(path.join(out, "poster-a5.html"), fill("a5"));
fs.writeFileSync(path.join(out, "post-square.html"), fill("square"));

const b = await open();
const ready = "document.fonts.ready.then(()=>Promise.all([...document.images].map(i=>i.complete?1:new Promise(r=>{i.onload=i.onerror=r}))))";
await b.go("file://" + path.join(out, "poster-a5.html"), 560, 794, 2);
await b.ev(ready);
await b.pdf(path.join(out, "poster-a5.pdf"), { printBackground: true, preferCSSPageSize: true });
await b.shot(path.join(out, "poster-a5.png"));
await b.go("file://" + path.join(out, "post-square.html"), 1080, 1080, 1);
await b.ev(ready);
await b.shot(path.join(out, "post-square.png"), { x: 0, y: 0, width: 1080, height: 1080 });
b.close();

const texts = `#NeverMiss church kit · ${name}
Church app link: https://${link}

1 · WHATSAPP MESSAGE FOR THE CHURCH GROUP (send with post-square.png, from 30 November)
Family, travelling this December? 🙏 You don't have to miss your tithe or your church while you're away.
Open the Churpay app → Give → Tithe → Recurring → Monthly. It reaches ${name} every month, with a receipt each time, and you can stop it any time.
On a Sunday you're away, check in online in the app.
Get the app: https://${link}
#NeverMiss

2 · PULPIT NOTICE · 30 SECONDS (6 and 13 December)
Church, many of us travel in December. You don't have to miss your tithe or your church while you are away. Open the Churpay app, tap Give, choose Tithe and your amount, then Recurring and Monthly. It reaches ${name} every month with a receipt, on your saved card, and you can stop it any time. On a Sunday you are away, check in online and stay with us. Never miss a Sunday, never miss a gift. #NeverMiss. The QR code is on the poster at the door.

3 · PULPIT NOTICE · 10 SECONDS (for the announcements slide)
Travelling this December? Set up your tithe as monthly in the Churpay app before you go. Scan the poster at the door. #NeverMiss

4 · CAPTION FOR THE CHURCH'S OWN FACEBOOK AND INSTAGRAM (with post-square.png)
Away this December? Never miss your tithe. 🙏 Set up monthly giving once in the Churpay app and it reaches ${name} every month, wherever you are. Scan the QR or open https://${link}
#NeverMiss #Churpay

5 · POSTER (poster-a5.pdf)
Print A5, full colour, on 170 g paper or heavier. Put them at the doors, the welcome desk and the children's desk from Sunday 29 November.
`;
fs.writeFileSync(path.join(out, "kit-texts.txt"), texts);
console.log(out);
