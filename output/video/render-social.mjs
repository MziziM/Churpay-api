import { browser } from "./cdp.mjs";
const b = await browser({ port: 9339 });
await b.size(1080, 1350, 1);
const base = "file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/social.html";
await b.go(base + "?post=cash", 2500);
const keys = await b.js("window.POSTS");
for (const k of keys) {
  await b.go(`${base}?post=${k}&r=${Date.now()}`, 1200);
  await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
  await b.sleep(300);
  await b.shot(`social/${k}.png`);
}
console.log(keys.join(" "));
await b.close();
