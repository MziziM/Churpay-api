import fs from "node:fs/promises";
import path from "node:path";
import { Presentation, PresentationFile } from "@oai/artifact-tool";

const ROOT = "/Users/mzizimzwakhe/Documents/Churpay-demo";
const TMP = path.join(ROOT, ".codex-tmp/churpay-conference-2026-08-05");
const OUTPUT = path.join(ROOT, "Churpay_One_Church_One_Financial_Future_2026-08-05.pptx");
const ASSETS = path.join(ROOT, "churpay-web/public/assets");

const C = {
  forest: "#082F2B",
  forest2: "#0D4740",
  ink: "#071B1A",
  teal: "#00A99D",
  mint: "#BDEAE2",
  cream: "#F5F0E6",
  warm: "#DCC9AA",
  white: "#FFFFFF",
  muted: "#AFC9C5",
  charcoal: "#172624",
};

const FONT = "Aptos";

async function bytes(file) {
  return new Uint8Array(await fs.readFile(file));
}

function addText(slide, text, position, style = {}) {
  const shape = slide.shapes.add({
    geometry: "textbox",
    position,
    fill: "none",
    line: { style: "solid", fill: "none", width: 0 },
  });
  shape.text = text;
  shape.text.style = {
    fontFamily: FONT,
    fontSize: style.fontSize ?? 24,
    color: style.color ?? C.white,
    bold: style.bold ?? false,
    italic: style.italic ?? false,
    alignment: style.alignment ?? "left",
    verticalAlignment: style.verticalAlignment ?? "middle",
    breakLine: false,
  };
  return shape;
}

function addRect(slide, position, fill, options = {}) {
  return slide.shapes.add({
    geometry: options.geometry ?? "rect",
    position,
    fill,
    line: options.line ?? { style: "solid", fill: "none", width: 0 },
    borderRadius: options.borderRadius,
    shadow: options.shadow,
  });
}

async function addImage(slide, file, position, options = {}) {
  const ext = path.extname(file).toLowerCase();
  const contentType =
    ext === ".jpg" || ext === ".jpeg" ? "image/jpeg" :
    ext === ".webp" ? "image/webp" :
    "image/png";
  return slide.images.add({
    blob: await bytes(file),
    contentType,
    alt: options.alt ?? path.basename(file),
    fit: options.fit ?? "cover",
    position,
    crop: options.crop,
    geometry: options.geometry,
    borderRadius: options.borderRadius,
  });
}

async function addLogo(slide, light = true, position = { left: 72, top: 642, width: 142, height: 36 }) {
  const file = path.join(ASSETS, `brand/churpay-logo${light ? "-light" : ""}.png`);
  return addImage(slide, file, position, { fit: "contain", alt: "Churpay" });
}

function addSlideNumber(slide, number, color = C.muted) {
  addText(slide, String(number).padStart(2, "0"), { left: 1196, top: 650, width: 44, height: 22 }, {
    fontSize: 12, color, bold: true, alignment: "right",
  });
}

function addRule(slide, x, y, w, color = C.teal, h = 4) {
  addRect(slide, { left: x, top: y, width: w, height: h }, color);
}

function addNotes(slide, paragraphs, sources) {
  const sourceBlock = [
    "",
    "[Sources]",
    ...sources.map((s) => `- ${s}`),
    "[/Sources]",
  ];
  slide.speakerNotes.textFrame.setText([...paragraphs, ...sourceBlock]);
  slide.speakerNotes.setVisible(true);
}

async function main() {
  await fs.mkdir(path.join(TMP, "rendered"), { recursive: true });

  const p = Presentation.create({ slideSize: { width: 1280, height: 720 } });

  // 1 — Opening
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-07-join-the-vision.png"),
      { left: 650, top: 0, width: 630, height: 720 },
      { fit: "cover", crop: { left: 0.08, top: 0, right: 0.02, bottom: 0 } },
    );
    addRect(s, { left: 0, top: 0, width: 735, height: 720 }, C.ink);
    addRect(s, { left: 620, top: 0, width: 130, height: 720 }, "#071B1AE8");
    await addLogo(s, true, { left: 72, top: 58, width: 170, height: 46 });
    addText(s, "ONE CHURCH.\nONE FINANCIAL\nFUTURE.", { left: 72, top: 170, width: 600, height: 250 }, {
      fontSize: 58, bold: true, color: C.white,
    });
    addRule(s, 72, 447, 112);
    addText(s, "Building Christianity’s bank of tomorrow—together.", { left: 72, top: 475, width: 540, height: 72 }, {
      fontSize: 27, color: C.mint,
    });
    addText(s, "CHURPAY · CONFERENCE VISION", { left: 72, top: 612, width: 390, height: 30 }, {
      fontSize: 14, color: C.muted, bold: true,
    });
    addNotes(s, [
      "Open slowly: “What if the next great Christian institution is not another building—but the infrastructure that helps all our buildings, ministries, and people build together?”",
      "Today I am not only presenting a product. I am inviting us to imagine what becomes possible when Christian unity moves from something we preach to something we practise.",
      "Churpay begins with a simple conviction: the Church already has faith, relationships, generosity, and a shared mission. What we have lacked is a trusted financial operating layer designed around the Church’s life.",
      "The vision is bold: to build toward Christianity’s bank of tomorrow. But the road begins humbly—with giving, trustworthy records, church operations, governance, and a community willing to build together.",
    ], [
      `${ROOT}/churpay-web/src/App.jsx`,
      `${ASSETS}/social/vision-week/day-07-join-the-vision.png`,
    ]);
  }

  // 2 — Scripture
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    addText(s, "JESUS PRAYED FOR A UNITY\nTHE WORLD COULD SEE.", { left: 72, top: 70, width: 1020, height: 116 }, {
      fontSize: 44, bold: true, color: C.white,
    });
    addRule(s, 72, 214, 96);
    addText(s, "“that all of them may be one …\nso that the world may believe\nthat you have sent me.”", { left: 142, top: 254, width: 980, height: 236 }, {
      fontSize: 47, color: C.cream, bold: true, alignment: "center",
    });
    addText(s, "JOHN 17:21 · NIV", { left: 420, top: 520, width: 440, height: 34 }, {
      fontSize: 16, color: C.mint, bold: true, alignment: "center",
    });
    addText(s, "Our oneness is part of our witness.", { left: 330, top: 584, width: 620, height: 48 }, {
      fontSize: 25, color: C.white, alignment: "center",
    });
    await addLogo(s, true);
    addSlideNumber(s, 2);
    addNotes(s, [
      "Jesus’ prayer in John 17 gives us the theological centre of this vision. He connects the credibility of our witness with visible unity. The world does not only hear our message; it watches how we live, serve, and build together.",
      "Unity here is deeper than branding, uniformity, or one organisation controlling everyone. It is a shared life in Christ that becomes visible through trust, cooperation, and mutual responsibility.",
      "My question is: if our spiritual unity should be visible, should it not also shape how we steward resources? Could our systems show the same oneness that our worship declares?",
      "That is where Churpay enters the story—not as a replacement for the Church, but as practical infrastructure that can help the Church act more like one body.",
    ], [
      "https://www.biblegateway.com/passage/?search=John+17%3A21&version=NIV",
      "https://www.biblegateway.com/passage/?search=Jn+17%3A23&version=NIV",
    ]);
  }

  // 3 — Fragmentation
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-02-the-banking-gap.png"),
      { left: 0, top: 0, width: 520, height: 720 },
      { fit: "cover", crop: { left: 0, top: 0.02, right: 0.04, bottom: 0 } },
    );
    addRect(s, { left: 468, top: 0, width: 812, height: 720 }, C.cream);
    addText(s, "WE WORSHIP TOGETHER.\nWE STILL BUILD\nFINANCIALLY ALONE.", { left: 560, top: 66, width: 650, height: 168 }, {
      fontSize: 40, bold: true, color: C.ink,
    });
    addRule(s, 560, 246, 88);
    const items = [
      ["Giving", "separated from the full life of the church"],
      ["Records", "scattered across tools, people, and spreadsheets"],
      ["Trust", "rebuilt from scratch in every congregation"],
      ["Capacity", "rarely compounds across the wider Christian community"],
    ];
    items.forEach(([head, body], i) => {
      const y = 292 + i * 78;
      addText(s, String(i + 1).padStart(2, "0"), { left: 560, top: y, width: 38, height: 32 }, {
        fontSize: 14, bold: true, color: C.teal,
      });
      addText(s, head, { left: 616, top: y - 2, width: 150, height: 34 }, {
        fontSize: 24, bold: true, color: C.ink,
      });
      addText(s, body, { left: 770, top: y - 2, width: 430, height: 40 }, {
        fontSize: 19, color: C.charcoal,
      });
    });
    await addLogo(s, false);
    addSlideNumber(s, 3, "#5C716E");
    addNotes(s, [
      "The Church is not short of generosity. Every week, Christians give, serve, volunteer, and carry communities. The problem is that our financial and operational activity is fragmented.",
      "A church may use one tool for giving, another for member records, spreadsheets for reconciliation, messages for follow-up, and a bank account that sees only transactions—not ministry context.",
      "This fragmentation creates unnecessary administration, weakens visibility, and means every church has to solve the same problems alone. We remain spiritually connected, but operationally isolated.",
      "The result is that our faithfulness does not easily compound into shared Christian capacity. The resources are present. The relationships are present. The mission is present. What is missing is connective infrastructure.",
      "Churpay’s opportunity is to close that gap, beginning at the level where trust is already lived: the local church.",
    ], [
      `${ROOT}/churpay-web/src/App.jsx`,
      `${ASSETS}/social/vision-week/day-02-the-banking-gap.png`,
    ]);
  }

  // 4 — Practical unity
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-06-one-community.png"),
      { left: 700, top: 54, width: 500, height: 612 },
      { fit: "cover", geometry: "roundRect", borderRadius: 22 },
    );
    addText(s, "ONENESS MUST BECOME\nPRACTICAL.", { left: 72, top: 84, width: 570, height: 118 }, {
      fontSize: 48, bold: true, color: C.white,
    });
    addText(s, "Not one denomination.\nNot one style.\nOne shared ability to build.", { left: 72, top: 246, width: 520, height: 126 }, {
      fontSize: 29, color: C.mint, bold: true,
    });
    addRule(s, 72, 410, 86);
    addText(s, "Shared standards", { left: 72, top: 446, width: 230, height: 38 }, {
      fontSize: 22, bold: true, color: C.white,
    });
    addText(s, "Trustworthy records", { left: 304, top: 446, width: 250, height: 38 }, {
      fontSize: 22, bold: true, color: C.white,
    });
    addText(s, "Connected participation", { left: 72, top: 514, width: 300, height: 38 }, {
      fontSize: 22, bold: true, color: C.white,
    });
    addText(s, "Transparent stewardship", { left: 374, top: 514, width: 280, height: 38 }, {
      fontSize: 22, bold: true, color: C.white,
    });
    await addLogo(s, true);
    addSlideNumber(s, 4);
    addNotes(s, [
      "When I say ‘one’, I do not mean one denomination, one worship style, or one central office. Christian unity does not erase the local church. It strengthens our ability to serve across difference.",
      "Practical unity means shared standards that leaders can trust. It means records that are clear enough for stewardship and governance. It means members can participate simply. It means the Church can learn from its collective rhythms without losing local responsibility.",
      "A body is one because its members are connected and coordinated, not because every member is identical.",
      "So the real design challenge is this: how do we preserve the identity and authority of each church while giving the wider Christian community the infrastructure to build together?",
      "Churpay is being designed around that balance—local church ownership, shared technology, and a long-term financial vision shaped by the community it serves.",
    ], [
      `${ASSETS}/social/vision-week/day-06-one-community.png`,
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
    ]);
  }

  // 5 — Product today
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    addText(s, "CHURPAY IS THE FIRST SHARED LAYER.", { left: 72, top: 66, width: 790, height: 64 }, {
      fontSize: 43, bold: true, color: C.ink,
    });
    addText(s, "Today, we begin with the weekly realities of church life.", { left: 72, top: 139, width: 670, height: 42 }, {
      fontSize: 23, color: "#49605C",
    });
    const phoneFiles = ["churpay-app-03-funds.png", "churpay-app-04-amount.png", "churpay-app-05-confirm.png"];
    const xs = [735, 900, 1065];
    for (let i = 0; i < phoneFiles.length; i++) {
      await addImage(
        s,
        path.join(ASSETS, "marketing", phoneFiles[i]),
        { left: xs[i], top: 156 + i * 18, width: 150, height: 390 },
        { fit: "contain", alt: `Churpay giving flow ${i + 1}` },
      );
    }
    const lines = [
      ["GIVE", "Browser, app, QR and recurring giving"],
      ["RECORD", "Funds, members, receipts and audit history"],
      ["OPERATE", "Attendance, care, events, volunteers and communication"],
      ["GOVERN", "Roles, reporting, reconciliation and compliance controls"],
    ];
    lines.forEach(([head, body], i) => {
      const y = 236 + i * 86;
      addText(s, head, { left: 72, top: y, width: 125, height: 32 }, {
        fontSize: 17, bold: true, color: C.teal,
      });
      addText(s, body, { left: 205, top: y - 4, width: 480, height: 42 }, {
        fontSize: 24, bold: true, color: C.ink,
      });
      if (i < lines.length - 1) addRect(s, { left: 205, top: y + 52, width: 450, height: 1 }, "#C9D6D2");
    });
    addText(s, "A platform today. A foundation for tomorrow.", { left: 735, top: 604, width: 475, height: 42 }, {
      fontSize: 22, bold: true, color: C.forest, alignment: "center",
    });
    await addLogo(s, false);
    addSlideNumber(s, 5, "#5C716E");
    addNotes(s, [
      "The bank vision begins with the work churches already do every week. Churpay is a platform today—not a bank—and it starts by making those rhythms more connected and trustworthy.",
      "Members and guests can give through secure browser links, the app, QR flows, and recurring giving. Churches can keep fund-level records, receipts, member context, and audit history. Leaders can bring finance, attendance, care, events, volunteers, communications, and reporting into one operating layer.",
      "Why start here? Because banking is ultimately built on trust, identity, transaction history, governance, and repeated behaviour. The Church already has those rhythms, but they are rarely connected in a way that can responsibly support future financial services.",
      "Churpay’s job now is to serve churches exceptionally well at this foundational layer: accurate records, easier participation, better reconciliation, and credible governance.",
    ], [
      `${ROOT}/churpay-web/src/App.jsx`,
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ASSETS}/marketing/churpay-app-03-funds.png`,
      `${ASSETS}/marketing/churpay-app-04-amount.png`,
      `${ASSETS}/marketing/churpay-app-05-confirm.png`,
    ]);
  }

  // 6 — Shared rhythm
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-03-financial-foundation.png"),
      { left: 800, top: 0, width: 480, height: 720 },
      { fit: "cover", crop: { left: 0.02, top: 0, right: 0, bottom: 0 } },
    );
    addRect(s, { left: 730, top: 0, width: 130, height: 720 }, "#082F2BE8");
    addText(s, "EVERY SHARED RHYTHM\nBUILDS TRUST.", { left: 72, top: 72, width: 650, height: 116 }, {
      fontSize: 46, bold: true, color: C.white,
    });
    addText(s, "Trust is not a slogan. It is a pattern repeated faithfully.", { left: 72, top: 202, width: 610, height: 50 }, {
      fontSize: 23, color: C.mint,
    });
    const steps = ["GIVE", "RECORD", "RECONCILE", "STEWARD", "BUILD"];
    addRect(s, { left: 110, top: 381, width: 560, height: 3 }, C.teal);
    steps.forEach((step, i) => {
      const x = 74 + i * 142;
      addRect(s, { left: x, top: 356, width: 54, height: 54 }, C.cream, {
        geometry: "ellipse", line: { style: "solid", fill: C.teal, width: 3 },
      });
      addText(s, String(i + 1), { left: x, top: 358, width: 54, height: 50 }, {
        fontSize: 19, bold: true, color: C.forest, alignment: "center",
      });
      addText(s, step, { left: x - 24, top: 430, width: 102, height: 34 }, {
        fontSize: 15, bold: true, color: C.white, alignment: "center",
      });
    });
    addText(s, "When thousands of faithful actions connect,\nnew Christian capacity becomes possible.", { left: 72, top: 516, width: 630, height: 82 }, {
      fontSize: 28, bold: true, color: C.cream,
    });
    await addLogo(s, true);
    addSlideNumber(s, 6);
    addNotes(s, [
      "A trusted financial future is not created in one announcement. It is created through repeated, verifiable rhythms.",
      "A gift is given. It is recorded accurately. The church reconciles it. Leaders steward it transparently. The community sees what was built. Then the cycle repeats.",
      "Each step matters. If we only move money, we miss ministry context. If we only store records, we do not build trust. If we only imagine the future without proving today’s stewardship, the vision remains a slogan.",
      "But when thousands of these faithful actions connect across churches, something new becomes possible: a clearer picture of Christian economic life, stronger financial readiness, shared learning, and future services designed around real community needs.",
      "That is the compounding power of oneness—not one large transaction, but many faithful rhythms connected by trustworthy infrastructure.",
    ], [
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ASSETS}/social/vision-week/day-03-financial-foundation.png`,
    ]);
  }

  // 7 — Roadmap
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-05-church-futures.png"),
      { left: 0, top: 0, width: 458, height: 720 },
      { fit: "cover", crop: { left: 0.02, top: 0, right: 0.02, bottom: 0 } },
    );
    addRect(s, { left: 420, top: 0, width: 860, height: 720 }, C.cream);
    addText(s, "PLATFORM NOW.\nFINANCIAL HOME NEXT.\nBANK VISION TOMORROW.", { left: 510, top: 62, width: 700, height: 152 }, {
      fontSize: 39, bold: true, color: C.ink,
    });
    const stages = [
      ["NOW", "Church operating layer", "Giving · records · operations · governance"],
      ["NEXT", "Christian financial home", "Financial readiness · partner services · community insight"],
      ["VISION", "A bank built for Christian life", "Saving · protection · opportunity · generational mission"],
    ];
    stages.forEach(([tag, head, body], i) => {
      const y = 264 + i * 112;
      addText(s, tag, { left: 510, top: y, width: 82, height: 28 }, {
        fontSize: 13, bold: true, color: C.teal,
      });
      addText(s, head, { left: 608, top: y - 6, width: 520, height: 36 }, {
        fontSize: 27, bold: true, color: C.ink,
      });
      addText(s, body, { left: 608, top: y + 34, width: 560, height: 34 }, {
        fontSize: 18, color: "#536A66",
      });
      if (i < stages.length - 1) addRect(s, { left: 608, top: y + 86, width: 538, height: 1 }, "#C4D3CF");
    });
    addText(s, "The future must be earned through trust, proof, partnership and regulation.", { left: 510, top: 615, width: 660, height: 44 }, {
      fontSize: 19, italic: true, color: C.forest,
    });
    await addLogo(s, false);
    addSlideNumber(s, 7, "#5C716E");
    addNotes(s, [
      "We must hold the vision boldly and describe the journey honestly. Churpay is a church operating and financial-record platform today. It is not presenting itself as a licensed bank.",
      "The next chapter is to become a trusted Christian financial home: stronger financial readiness, useful partner services, better insight, and products shaped around the actual rhythms of churches and believers.",
      "The long-term vision is a bank built for Christian life—supporting saving, protection, opportunity, and generational mission. Any regulated service must be developed responsibly through evidence, appropriate partnerships, compliance, and the permissions required by law.",
      "This sequence matters. We do not begin by borrowing the word ‘bank’. We begin by earning trust—church by church, transaction by transaction, reconciliation by reconciliation.",
      "If we do the foundational work well, the bank of tomorrow will not be a dream imported from somewhere else. It will emerge from the faithful economic life of the Church itself.",
    ], [
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ROOT}/churpay-web/src/App.jsx`,
      `${ASSETS}/social/vision-week/day-05-church-futures.png`,
    ]);
  }

  // 8 — Founding builders
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-01-the-vision.png"),
      { left: 720, top: 0, width: 560, height: 720 },
      { fit: "cover", crop: { left: 0.07, top: 0, right: 0, bottom: 0 } },
    );
    addRect(s, { left: 658, top: 0, width: 120, height: 720 }, "#071B1AE8");
    addText(s, "CHURCH LEADERS ARE NOT\nJUST CUSTOMERS.", { left: 72, top: 68, width: 600, height: 102 }, {
      fontSize: 40, bold: true, color: C.white,
    });
    addText(s, "You are founding builders.", { left: 72, top: 176, width: 580, height: 56 }, {
      fontSize: 35, bold: true, color: C.teal,
    });
    const actions = [
      ["01", "Bring your church onto the shared layer."],
      ["02", "Champion simple, trusted member participation."],
      ["03", "Shape the standards, governance and safeguards."],
      ["04", "Build evidence the wider Church can trust."],
    ];
    actions.forEach(([num, body], i) => {
      const y = 284 + i * 72;
      addText(s, num, { left: 72, top: y, width: 40, height: 32 }, {
        fontSize: 14, bold: true, color: C.mint,
      });
      addText(s, body, { left: 132, top: y - 4, width: 500, height: 42 }, {
        fontSize: 23, bold: true, color: C.white,
      });
    });
    addText(s, "The bank vision begins with churches willing to build the foundation.", { left: 72, top: 592, width: 580, height: 58 }, {
      fontSize: 22, color: C.mint,
    });
    await addLogo(s, true);
    addSlideNumber(s, 8);
    addNotes(s, [
      "A community-shaped financial future cannot be built by a technology company alone. It has to be built with the Church.",
      "That changes the role of church leaders. You are not simply customers choosing software. You are founding builders helping define what trustworthy Christian financial infrastructure should look like.",
      "First, bring your church onto the shared layer so the foundation reflects real church life. Second, champion simple member participation, because systems only become meaningful through use. Third, help shape standards, governance, safeguards, and accountability. Fourth, build credible evidence—real improvements in giving, reconciliation, administration, and ministry outcomes.",
      "The strongest version of Churpay will not be the one with the loudest claim. It will be the one the Church has tested, refined, governed, and trusted together.",
      "The bank vision begins now, with churches willing to build the foundation before the institution carries the name.",
    ], [
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ASSETS}/social/vision-week/day-01-the-vision.png`,
    ]);
  }

  // 9 — Close
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-04-finance-ready.png"),
      { left: 0, top: 0, width: 1280, height: 720 },
      { fit: "cover", crop: { left: 0, top: 0.08, right: 0, bottom: 0.02 } },
    );
    addRect(s, { left: 0, top: 0, width: 1280, height: 720 }, "#071B1AD9");
    await addLogo(s, true, { left: 72, top: 56, width: 170, height: 46 });
    addText(s, "LET THE WORLD SEE\nWHAT BECOMES POSSIBLE\nWHEN THE CHURCH\nBECOMES ONE.", { left: 160, top: 156, width: 960, height: 260 }, {
      fontSize: 49, bold: true, color: C.white, alignment: "center",
    });
    addRule(s, 548, 454, 184);
    addText(s, "Build with us. Join Churpay.", { left: 330, top: 490, width: 620, height: 58 }, {
      fontSize: 31, bold: true, color: C.mint, alignment: "center",
    });
    addText(s, "Christianity’s bank of tomorrow starts with our oneness today.", { left: 268, top: 566, width: 744, height: 46 }, {
      fontSize: 21, color: C.white, alignment: "center",
    });
    addSlideNumber(s, 9);
    addNotes(s, [
      "Close by returning to Jesus’ prayer. The world is meant to see something in our oneness.",
      "What if it sees churches that do not only gather together, but build together? What if it sees generosity becoming transparent stewardship, trusted records becoming shared capacity, and local faithfulness becoming generational opportunity?",
      "That is the Churpay vision: a platform today, a Christian financial home in the next chapter, and—over time—a bank shaped around the life and mission of the Church.",
      "The invitation is simple. Do not wait for the finished institution before becoming part of the vision. Help us build the trustworthy foundation now.",
      "Bring your church. Shape the standards. Strengthen the evidence. Walk with us from giving, to growing, to owning.",
      "Christianity’s bank of tomorrow starts with our oneness today. Build with us. Join Churpay.",
      "Pause. Thank the audience, then direct interested leaders to the Churpay team or conference follow-up point.",
    ], [
      "https://www.biblegateway.com/passage/?search=John+17%3A21&version=NIV",
      `${ASSETS}/social/vision-week/day-04-finance-ready.png`,
    ]);
  }

  for (const [index, slide] of p.slides.items.entries()) {
    const stem = `slide-${String(index + 1).padStart(2, "0")}`;
    const png = await p.export({ slide, format: "png", scale: 1.5 });
    await fs.writeFile(path.join(TMP, "rendered", `${stem}.png`), new Uint8Array(await png.arrayBuffer()));
    const layout = await slide.export({ format: "layout" });
    await fs.writeFile(path.join(TMP, "rendered", `${stem}.layout.json`), await layout.text());
  }

  const montage = await p.export({ format: "webp", montage: true, scale: 1 });
  await fs.writeFile(path.join(TMP, "deck-montage.webp"), new Uint8Array(await montage.arrayBuffer()));

  const pptx = await PresentationFile.exportPptx(p);
  await pptx.save(OUTPUT);
  console.log(OUTPUT);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
