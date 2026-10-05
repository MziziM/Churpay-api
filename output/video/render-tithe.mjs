import fs from "node:fs";
import { browser } from "./cdp.mjs";
const SPRITE = fs.readFileSync("/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/illustrations-sunset.svg.html", "utf8");
const times = process.argv[2] === "stills" ? [1.6, 4.9, 9.0, 11.0, 14.0, 18.0, 22.5, 27.5] : null;
const b = await browser({ port: 9340 });
await b.size(1080, 1920, 1);
await b.go("file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/tithe.html", 2500);
await b.js(`document.getElementById('sprite').innerHTML = ${JSON.stringify(SPRITE)}; 1`);
await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
await b.sleep(500);
const FPS = 30, LEN = 30;
const list = times || Array.from({ length: FPS * LEN }, (_, i) => i / FPS);
let i = 0;
for (const t of list) {
  await b.js(`render(${t})`);
  const r = await b.send("Page.captureScreenshot", { format: "jpeg", quality: 92 });
  fs.writeFileSync(times ? `tithe-frames/still-${t}.jpg` : `tithe-frames/f${String(i).padStart(4, "0")}.jpg`, Buffer.from(r.data, "base64"));
  i++;
}
console.log("frames", i);
await b.close();
