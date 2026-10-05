// node make-scripts.js → shorts/VOICEOVER-SCRIPTS.txt (one script per video, timed to its scenes)
global.window = {};
require("./shorts-spec.js");
const fs = require("fs");
const VO = {
  tithe: ["Want to give your tithe in ten seconds?", "Open Churpay, and tap Tithe.", "Choose your amount. Once, or every month.", "Pay by card. You see the small fee before you pay.", "Done. Your receipt is right there in the app.", "And your gifts add up for your 18A tax certificate every February.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  monthly: ["Set your tithe once, and it gives every month.", "Pick the fund and the amount, then choose Monthly.", "Tap Set Up Monthly. It goes on the same day every month.", "Want to stop? Open Profile, Recurring plans, and tap Stop, any time.", "Tithe, building, missions: every plan in one place, and you can add another any time.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  guest: ["Visiting a church? You can give as a guest.", "Pick the fund and the amount.", "Just your name and email, for your receipt. Or give anonymously.", "Done. Your receipt comes by email, and you can create an account later.", "Give at your church with Churpay. Find out more at churpay dot com."],
  projects: ["Give to the new roof, and watch it grow.", "See what your church is building: the roof, youth camp, the feeding scheme.", "Watch every rand add up: what is raised, and what is still to go.", "And support a project with one tap.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  checkin: ["Check your whole family in, with one tap.", "Open Church Life, and tap Check in.", "Tick who is here today. Your spouse, the kids, even Gogo.", "Check everyone in at once. The kids get their pickup codes.", "And you're in. Welcome.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  kids: ["Sunday school pickup, made safe.", "The children check in at the kids desk, and allergies show up for the teachers.", "Every family gets a pickup code, and labels for the children.", "After church, collect with the code. Only an approved adult, never on a name alone.", "Safer Sundays with Churpay. See more at churpay dot com."],
  apologies: ["Can't make it on Sunday? Let your church know.", "Choose who is away, and which service.", "Say why, if you want to.", "Done. Your pastor knows, and you can still give while you are away.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  churchlife: ["Your church, in your pocket.", "Everything for Sunday: check in, prayer, events, your family.", "Serving this week? Confirm your roster right there.", "And never miss what is happening at church.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  scan: ["At church? Just scan the QR.", "Point your phone at the Churpay QR.", "Check in, or give at the kiosk.", "And you're checked in.", "Ask your church about Churpay. Get the app at churpay dot com slash app."],
  visitor: ["Welcome every visitor by name.", "At the door, find a member, or welcome someone new.", "For a new person, just a name and a phone. A first-time decision can be noted too.", "And the pastor's team calls them this week.", "Welcome every visitor with Churpay. Book a demo at churpay dot com."],
  cash: ["Count the offering, without the stress.", "A recorder and a witness, each with their own PIN.", "Count each fund, and see the total.", "Saved, and sent to the church admin to approve.", "Then it becomes one bank deposit in the portal.", "Cash, counted properly. Book a demo at churpay dot com."],
  pastor: ["Pastor, who needs you this week?", "Your week on one screen: this Sunday, last Sunday, new converts.", "See who needs a visit or a call, and every prayer request.", "Message the church, and see the month's giving.", "For pastors, on Churpay. Book a demo at churpay dot com."],
  money: ["Your church's money, at a glance.", "Everything on one page: this Sunday, what needs you, and the month.", "Every gift by fund: app, web and cash, and your regular givers.", "And paid out into your church's own bank account.", "Start free on Churpay. Sign up at churpay dot com."],
  plan: ["Plan Sunday, and send it to the team.", "Songs, prayer, the Word, all in order.", "Put the teams on the service: worship, ushers, media, kids.", "Publish, and everyone sees it on their phone.", "Plan Sundays on Churpay. Book a demo at churpay dot com."],
  what: ["What is Churpay?", "For members: give, check in, and church life.", "For Sundays: door check-in, children, and the cash count.", "For pastors: who needs a visit, services and messages.", "For the church office: money, people and service plans.", "Start free. Sign up your church at churpay dot com."],
};
const clock = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
let doc = "CHURPAY SHORT VIDEOS · VOICEOVER SCRIPTS\n\nHOW TO RECORD (CapCut)\n- Open the video in CapCut, tap Audio > Voiceover, and read along. Each line starts at the time shown.\n- Warm, unhurried, like talking to one person. A quiet room, phone close.\n- If a line runs long, trim the pause after it in CapCut; the captions already say the same thing.\n- isiZulu and Sesotho: read your own translation of the same lines over the same video.\n- Export at 1080 x 1920. Use the -tiktok file for TikTok, Instagram and Facebook, and the -whatsapp file for Status.\n";
for (const [id, v] of Object.entries(window.SHORTS)) {
  let at = 0; const times = v.scenes.map((s) => { const a = at; at += s.dur || 4.4; return a; });
  const lines = VO[id] || [];
  doc += `\n\n========================================\n${v.title.toUpperCase()}\nFiles: churpay-${id}-tiktok.mp4 / churpay-${id}-whatsapp.mp4 · ${Math.round(at)} seconds · for ${v.audience}\n\n`;
  v.scenes.forEach((s, i) => {
    const onScreen = s.visual && s.visual.kind === "end" ? `${v.endTitle || "Ask your church about Churpay"} · ${v.endLink || "churpay.com/app"}` : `${s.eyebrow ? s.eyebrow + " · " : ""}${s.title}`;
    doc += `${clock(times[i])}  [${onScreen}]\n       "${lines[i] || ""}"\n`;
  });
}
fs.writeFileSync("shorts/VOICEOVER-SCRIPTS.txt", doc);
console.log("written", Object.keys(window.SHORTS).length, "scripts");
