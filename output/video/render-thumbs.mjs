import fs from "node:fs";
import { browser } from "./cdp.mjs";
import { execFileSync } from "node:child_process";
const SPRITE = fs.readFileSync("/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/illustrations-sunset.svg.html", "utf8");
const HOW = [["join", "Join your church", "For members"], ["give", "Give your tithe or offering", "For members"], ["monthly", "Give every month", "For members"], ["checkin", "Check in your family", "For members"], ["history", "Your giving and 18A certificate", "For members"], ["apologies", "Can’t attend? Send apologies", "For members"], ["register", "Register your church", "For churches"], ["door", "Check in at the door", "For churches"], ["kids", "Kids check-in and safe pickup", "For churches"], ["cash", "Count the cash after church", "For churches"], ["plan", "Plan Sunday’s service", "For pastors and admins"], ["money", "Giving and payouts", "For church admins"], ["pastor", "The pastor app", "For pastors"]];
const SHORT = [["tithe", "Tithe in 10 seconds"], ["monthly", "Give every month"], ["guest", "Give as a guest"], ["projects", "Give to the new roof"], ["checkin", "Check in your family"], ["kids", "Safe kids pickup"], ["apologies", "Can’t make it Sunday?"], ["churchlife", "Your church in your pocket"], ["scan", "Scan to check in or give"], ["visitor", "Welcome every visitor"], ["cash", "Count the offering"], ["pastor", "Pastor, who needs you?"], ["money", "Your church’s money"], ["plan", "Plan Sunday"], ["what", "What is Churpay?"]];
const b = await browser({ port: 9360 });
async function one(kind, id, title, who, out) {
  const [w, h] = kind === "howto" ? [1920, 1080] : [1080, 1920];
  await b.size(w, h, 1);
  await b.go(`file:///Users/mzizimzwakhe/Documents/Churpay-demo/output/video/thumb.html?kind=${kind}&v=${id}&title=${encodeURIComponent(title)}&who=${encodeURIComponent(who || "")}`, 1200);
  await b.js(`document.getElementById('sprite').innerHTML = ${JSON.stringify(SPRITE)}; document.fonts.ready.then(()=>Promise.all([...document.images].map(im=>im.complete?1:new Promise(r=>{im.onload=im.onerror=r}))))`);
  await b.sleep(250);
  await b.shot(out + ".png");
  execFileSync("ffmpeg", ["-loglevel", "error", "-y", "-i", out + ".png", "-vf", kind === "howto" ? "scale=1280:720:flags=lanczos" : "scale=1080:1920", "-q:v", "2", out + ".jpg"]);
  fs.rmSync(out + ".png");
}
for (const [id, title, who] of HOW) await one("howto", id, title, who, `howtos/churpay-${id}-thumb`);
for (const [id, title] of SHORT) await one("short", id, title, "", `shorts/churpay-${id}-cover`);
await b.close(); console.log("thumbs", HOW.length, "covers", SHORT.length);
