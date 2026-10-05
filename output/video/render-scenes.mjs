import { browser } from "./cdp.mjs";
const b = await browser({ port: 9336 });
await b.size(1920, 1080, 1);
const base = "file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/scenes.html";
await b.go(base + "?scene=0", 2500);
const count = await b.js("window.SCENE_COUNT");
for (let i = 0; i < count; i++) {
  await b.go(`${base}?scene=${i}&r=${Date.now()}`, 1500);
  await b.js("document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))");
  await b.sleep(300);
  await b.shot(`frames/scene-${String(i).padStart(2, "0")}.png`);
}
console.log("rendered", count);
await b.close();
