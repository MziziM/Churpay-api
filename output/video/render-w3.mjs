import { browser } from "./cdp.mjs";
const b = await browser({ port: 9342 });
await b.size(1080, 1350, 1);
const base = "file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/social.html";
for (const k of (process.argv[2] || "online,compare,members").split(",")) {
  await b.go(`${base}?post=${k}&r=${Date.now()}`, 1500);
  await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
  await b.sleep(300);
  await b.shot(`social/${k}.png`);
}
await b.close();
console.log("rendered");
