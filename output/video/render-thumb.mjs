import { browser } from "./cdp.mjs";
const b = await browser({ port: 9338 });
await b.size(1920, 1080, 1);
await b.go("file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/scenes.html?scene=18", 2500);
await b.js("document.fonts.ready.then(()=>1)"); await b.sleep(500);
await b.shot("frames/thumb.png"); await b.close();
