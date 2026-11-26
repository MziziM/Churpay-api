import fs from "node:fs/promises";
import path from "node:path";
import { Presentation, PresentationFile } from "@oai/artifact-tool";

const ROOT = "/Users/mzizimzwakhe/Documents/Churpay-demo";
const TMP = path.join(ROOT, ".codex-tmp/churpay-conference-v2");
const OUTPUT = path.join(ROOT, "Churpay_Christianity_Bank_of_Tomorrow_Vision_V2_2026-08-05.pptx");
const ASSETS = path.join(ROOT, "churpay-web/public/assets");

const C = {
  forest: "#082F2B",
  forest2: "#0D4740",
  ink: "#061B19",
  teal: "#00A99D",
  mint: "#BDEAE2",
  cream: "#F5F0E6",
  white: "#FFFFFF",
  muted: "#AFC9C5",
  stone: "#556B67",
  line: "#C7D6D2",
  black: "#061110",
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
  });
}

async function addImage(slide, file, position, options = {}) {
  const ext = path.extname(file).toLowerCase();
  const contentType =
    ext === ".jpg" || ext === ".jpeg" ? "image/jpeg" :
    ext === ".webp" ? "image/webp" : "image/png";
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
  return addImage(
    slide,
    path.join(ASSETS, `brand/churpay-logo${light ? "-light" : ""}.png`),
    position,
    { fit: "contain", alt: "Churpay" },
  );
}

function addRule(slide, x, y, w, color = C.teal, h = 4) {
  addRect(slide, { left: x, top: y, width: w, height: h }, color);
}

function addSlideNumber(slide, n, color = C.muted) {
  addText(slide, String(n).padStart(2, "0"), { left: 1190, top: 650, width: 50, height: 20 }, {
    fontSize: 12, bold: true, color, alignment: "right",
  });
}

function addSourceLine(slide, text, dark = true) {
  addText(slide, text, { left: 72, top: 606, width: 1070, height: 30 }, {
    fontSize: 14, color: dark ? "#647873" : C.muted,
  });
}

function addNotes(slide, paragraphs, sources) {
  slide.speakerNotes.textFrame.setText([
    ...paragraphs,
    "",
    "[Sources]",
    ...sources.map((s) => `- ${s}`),
    "[/Sources]",
  ]);
  slide.speakerNotes.setVisible(true);
}

async function main() {
  await fs.mkdir(path.join(TMP, "rendered"), { recursive: true });
  const p = Presentation.create({ slideSize: { width: 1280, height: 720 } });

  // 1 — The real thesis
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-05-church-futures.png"),
      { left: 690, top: 0, width: 590, height: 720 },
      { fit: "cover", crop: { left: 0.03, top: 0, right: 0, bottom: 0 } },
    );
    addRect(s, { left: 0, top: 0, width: 760, height: 720 }, C.ink);
    addRect(s, { left: 650, top: 0, width: 140, height: 720 }, "#061B19E8");
    await addLogo(s, true, { left: 72, top: 52, width: 170, height: 46 });
    addText(s, "WE ARE NOT\nSHORT OF FAITH.", { left: 72, top: 150, width: 620, height: 150 }, {
      fontSize: 55, bold: true, color: C.white,
    });
    addText(s, "WE ARE SHORT OF\nFINANCIAL POWER.", { left: 72, top: 310, width: 620, height: 150 }, {
      fontSize: 55, bold: true, color: C.teal,
    });
    addRule(s, 72, 492, 110);
    addText(s, "Why the Black Church must build Christianity’s bank of tomorrow.", { left: 72, top: 518, width: 575, height: 72 }, {
      fontSize: 25, color: C.mint,
    });
    addText(s, "CHURPAY · CONFERENCE VISION", { left: 72, top: 618, width: 390, height: 26 }, {
      fontSize: 14, bold: true, color: C.muted,
    });
    addNotes(s, [
      "Open with conviction: “The Black Church is not short of prayer. We are not short of generosity. We are not short of vision. We are short of financial power.”",
      "We have planted churches in tents, classrooms, garages and community halls. We have bought chairs one fundraiser at a time. We have built sanctuaries from the pockets of ordinary people who were already carrying unequal households.",
      "This presentation is not mainly about an app. It is about why the Church needs financial infrastructure of its own—and why Churpay can become one part of that foundation.",
      "The question is not whether we can give. We have proved that. The question is whether our giving can become assets, creditworthiness, protection, opportunity and generational ownership.",
    ], [
      `${ASSETS}/social/vision-week/day-05-church-futures.png`,
      `${ROOT}/churpay-web/src/App.jsx`,
    ]);
  }

  // 2 — Scripture anchor
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    addText(s, "JESUS CONNECTED OUR WITNESS\nTO OUR ONENESS.", { left: 72, top: 64, width: 1030, height: 112 }, {
      fontSize: 43, bold: true, color: C.white,
    });
    addRule(s, 72, 205, 98);
    addText(s, "“that all of them may be one …\nso that the world may believe\nthat you have sent me.”", { left: 142, top: 246, width: 980, height: 236 }, {
      fontSize: 47, bold: true, color: C.cream, alignment: "center",
    });
    addText(s, "JOHN 17:21 · NIV", { left: 420, top: 512, width: 440, height: 32 }, {
      fontSize: 16, bold: true, color: C.mint, alignment: "center",
    });
    addText(s, "If our oneness must be visible, it must become economic too.", { left: 262, top: 570, width: 756, height: 46 }, {
      fontSize: 24, color: C.white, alignment: "center",
    });
    await addLogo(s, true);
    addSlideNumber(s, 2);
    addNotes(s, [
      "Jesus does not pray for a unity that remains invisible. He says the world should be able to see something in the way His people become one.",
      "We usually apply this to worship, doctrine and fellowship. But oneness must also touch stewardship. If we remain financially isolated, each church keeps starting from zero while the wider body never develops shared strength.",
      "Economic oneness does not mean one pastor controls everyone’s money. It means trusted standards, transparent records, shared learning and institutions designed to help the whole body build.",
      "The Church already behaves like one body in prayer. The vision is to help it build like one body too.",
    ], [
      "https://www.biblegateway.com/passage/?search=John+17%3A21&version=NIV",
      "https://www.biblegateway.com/passage/?search=Jn+17%3A23&version=NIV",
    ]);
  }

  // 3 — The lived Black church reality
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-02-the-banking-gap.png"),
      { left: 0, top: 0, width: 515, height: 720 },
      { fit: "cover", crop: { left: 0, top: 0.02, right: 0.04, bottom: 0 } },
    );
    addRect(s, { left: 475, top: 0, width: 805, height: 720 }, C.cream);
    addText(s, "WHY DO SO MANY BLACK CHURCHES\nSTART IN TENTS, CLASSROOMS\nAND RENTED HALLS?", { left: 555, top: 64, width: 660, height: 164 }, {
      fontSize: 39, bold: true, color: C.ink,
    });
    addRule(s, 555, 254, 96);
    addText(s, "NOT LESS FAITH.", { left: 555, top: 294, width: 540, height: 48 }, {
      fontSize: 30, bold: true, color: C.teal,
    });
    addText(s, "Less inherited land.\nLess collateral.\nLess access to patient property finance.\nNo shared institution built for the journey.", { left: 555, top: 352, width: 610, height: 184 }, {
      fontSize: 27, bold: true, color: C.ink,
    });
    addText(s, "A new church does not only plant a ministry. It must build its financial history from zero.", { left: 555, top: 558, width: 600, height: 64 }, {
      fontSize: 20, color: C.stone,
    });
    await addLogo(s, false);
    addSlideNumber(s, 3, C.stone);
    addNotes(s, [
      "Ask the audience to picture the familiar journey: a new church hires a school classroom for Sunday. It cannot install permanent equipment. It cannot run programmes whenever it wants. It cannot use the property as an asset. Every building improvement benefits someone else’s balance sheet.",
      "This is not evidence of weaker faith. It reflects the starting point: less inherited property, less collateral, less accumulated capital and fewer specialised institutions willing to finance the journey from congregation to property owner.",
      "Parliament heard in 2025 that most Black South Africans do not have an asset base comparable to white South Africans that can be leveraged when borrowing. Churches are formed from those same households.",
      "The contrast is not that every white or established church is wealthy. It is that many established churches begin inside systems with land, denominational balance sheets, finance units and reusable capital. Independent Black churches often begin alone.",
    ], [
      "https://www.parliament.gov.za/news/credit-lending-discriminatory-joint-committee-meeting-hears",
      `${ASSETS}/social/vision-week/day-02-the-banking-gap.png`,
    ]);
  }

  // 4 — National balance-sheet evidence
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    addText(s, "THE CHURCH INHERITS THE\nHOUSEHOLD BALANCE SHEET.", { left: 72, top: 58, width: 970, height: 112 }, {
      fontSize: 43, bold: true, color: C.ink,
    });
    addText(s, "South Africa’s racial wealth gap enters the offering basket.", { left: 72, top: 178, width: 820, height: 42 }, {
      fontSize: 24, color: C.stone,
    });
    addRule(s, 72, 244, 100);
    const stats = [
      ["4.7×", "average annual household income", "R143,632 Black African\nR676,375 white"],
      ["20×", "average income from capital", "R1,053 Black African\nR21,521 white"],
      ["15.4%", "Black African-headed households in wealth quintile 5", "versus 92.4% of\nwhite-headed households"],
    ];
    stats.forEach(([big, label, detail], i) => {
      const x = 72 + i * 392;
      addText(s, big, { left: x, top: 284, width: 330, height: 100 }, {
        fontSize: 66, bold: true, color: C.teal,
      });
      addText(s, label, { left: x, top: 386, width: 330, height: 64 }, {
        fontSize: 20, bold: true, color: C.ink,
      });
      addText(s, detail, { left: x, top: 458, width: 330, height: 70 }, {
        fontSize: 19, color: C.stone,
      });
      if (i < 2) addRect(s, { left: x + 350, top: 286, width: 1, height: 245 }, C.line);
    });
    addText(s, "A bank sees collateral and capital. It does not see how faithfully a church has served its community.", { left: 72, top: 550, width: 1060, height: 45 }, {
      fontSize: 23, bold: true, color: C.forest,
    });
    addSourceLine(s, "Sources: Statistics South Africa, IES 2022/23 and Census 2022 socioeconomic profile.");
    await addLogo(s, false);
    addSlideNumber(s, 4, C.stone);
    addNotes(s, [
      "These are national household figures, not church balance sheets—but churches are funded by households, so the connection is direct.",
      "Statistics South Africa reports average annual household income of about R143,632 for Black African households and R676,375 for white households: roughly 4.7 times more.",
      "The difference in capital income is even sharper: roughly twenty times. And only 15.4 percent of Black African-headed households sit in the highest wealth quintile, compared with 92.4 percent of white-headed households.",
      "This means a Black church frequently asks members with less income, less accumulated wealth and less capital income to fund land, construction and ministry entirely from present-day cash flow.",
      "That is why the solution cannot simply be ‘raise a bigger offering’. We need an institution that helps faithfulness become a financial track record and helps fragmented capital begin to compound.",
    ], [
      "https://www.statssa.gov.za/publications/P0100/P01002022.pdf",
      "https://www.statssa.gov.za/publications/Report-No-03-01-36/Report-No-03-01-362022.pdf",
      "https://www.parliament.gov.za/news/credit-lending-discriminatory-joint-committee-meeting-hears",
    ]);
  }

  // 5 — Direct church-property evidence
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    addText(s, "WHEN A CHURCH RENTS,\nMINISTRY SHRINKS TO SUNDAY.", { left: 72, top: 54, width: 970, height: 112 }, {
      fontSize: 43, bold: true, color: C.white,
    });
    addText(s, "A Vaal Triangle study gives numbers to a familiar experience.", { left: 72, top: 176, width: 860, height: 42 }, {
      fontSize: 23, color: C.mint,
    });
    const stats = [
      ["64%", "said borrowing rules could make church property finance difficult"],
      ["70%", "said rented facilities can restrict church activity to Sundays"],
      ["83%", "said churches cannot alter rented property"],
    ];
    stats.forEach(([big, label], i) => {
      const x = 72 + i * 390;
      addText(s, big, { left: x, top: 275, width: 320, height: 104 }, {
        fontSize: 72, bold: true, color: C.teal,
      });
      addText(s, label, { left: x, top: 388, width: 320, height: 100 }, {
        fontSize: 22, bold: true, color: C.white,
      });
      if (i < 2) addRect(s, { left: x + 350, top: 286, width: 1, height: 220 }, "#3A625D");
    });
    addText(s, "270 respondents · 93% Black · urban independent churches · 2012", { left: 72, top: 534, width: 900, height: 34 }, {
      fontSize: 18, bold: true, color: C.mint,
    });
    addText(s, "Directional evidence from a convenience sample—not a national estimate.", { left: 72, top: 574, width: 900, height: 32 }, {
      fontSize: 16, italic: true, color: C.muted,
    });
    addSourceLine(s, "Source: ET Molapisi, North-West University, 2012.", false);
    await addLogo(s, true);
    addSlideNumber(s, 5);
    addNotes(s, [
      "South Africa does not publish a national dataset telling us how many Black churches were denied property loans or worship in temporary venues. That data gap is itself significant.",
      "One detailed North-West University study surveyed 270 people in urban independent churches in the Vaal Triangle; 93 percent of participants were Black. It was a convenience sample, so these figures are directional rather than national.",
      "Still, the pattern is unmistakable: 64 percent agreed that borrowing rules could make church property finance difficult. Seventy percent agreed rented facilities can limit activity to Sundays. Eighty-three percent agreed churches cannot alter rented property.",
      "A rented classroom may hold a Sunday service, but it cannot easily become a weekday youth centre, counselling space, training hub, community kitchen or income-generating asset.",
      "Property is not only where worship happens. It is infrastructure for ministry, community service and long-term institutional strength.",
    ], [
      "https://repository.nwu.ac.za/bitstreams/0d02dd10-1d6d-4bac-ab97-ceecc5759275/download",
      "https://hts.org.za/index.php/hts/article/view/3825/8883",
    ]);
  }

  // 6 — The counterpart difference
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-04-finance-ready.png"),
      { left: 850, top: 0, width: 430, height: 720 },
      { fit: "cover", crop: { left: 0.03, top: 0, right: 0, bottom: 0 } },
    );
    addRect(s, { left: 800, top: 0, width: 100, height: 720 }, "#F5F0E6E8");
    addText(s, "THE DIFFERENCE IS NOT FAITH.\nIT IS FINANCIAL ARCHITECTURE.", { left: 72, top: 58, width: 720, height: 110 }, {
      fontSize: 40, bold: true, color: C.ink,
    });
    addRule(s, 72, 198, 96);
    const examples = [
      [">R3.5bn", "The Methodist finance unit reports administering insurance across this value of church assets."],
      ["LOAN FUND", "FELSISA’s assistance fund lends to congregations for acquiring and maintaining facilities."],
      ["70 LOANS", "A CDT Foundation profile reported this many active church-property loans."],
    ];
    examples.forEach(([head, body], i) => {
      const y = 244 + i * 116;
      addText(s, head, { left: 72, top: y, width: 190, height: 50 }, {
        fontSize: 27, bold: true, color: C.teal,
      });
      addText(s, body, { left: 270, top: y - 2, width: 500, height: 72 }, {
        fontSize: 20, color: C.ink,
      });
      if (i < 2) addRect(s, { left: 270, top: y + 89, width: 475, height: 1 }, C.line);
    });
    addText(s, "What others inherited or organised, we must now build together.", { left: 72, top: 595, width: 700, height: 45 }, {
      fontSize: 24, bold: true, color: C.forest,
    });
    await addLogo(s, false);
    addSlideNumber(s, 6, C.stone);
    addNotes(s, [
      "The point is not that every established denomination or white congregation is wealthy. Many also struggle. The point is that financial architecture changes what struggle looks like.",
      "The Methodist Church of Southern Africa reports a central finance unit administering insurance over more than R3.5 billion in church assets. FELSISA describes an assistance fund that makes loans to congregations for acquiring and maintaining church facilities.",
      "The CDT Foundation exists specifically to finance Christian property transactions. Its history says it was established during apartheid because banks were reluctant to lend to Black churches, and its profile reported seventy active loans in the latest year described.",
      "These examples show what becomes possible when churches do not approach every project as isolated beggars. Assets can be pooled, risk can be understood, expertise can be shared and capital can be reused.",
      "What others inherited or organised, we must now build together.",
    ], [
      "https://methodist.org.za/index.php/finance-unit/",
      "https://felsisa.org.za/en/donations/",
      "https://activeshareholder.co.za/shareholders/",
      `${ASSETS}/social/vision-week/day-04-finance-ready.png`,
    ]);
  }

  // 7 — Begging vs compounding
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-01-the-vision.png"),
      { left: 0, top: 0, width: 1280, height: 720 },
      { fit: "cover", crop: { left: 0, top: 0.04, right: 0, bottom: 0.02 } },
    );
    addRect(s, { left: 0, top: 0, width: 1280, height: 720 }, "#061B19E3");
    addText(s, "BEGGING IS WHAT HAPPENS\nWHEN NOTHING COMPOUNDS.", { left: 120, top: 104, width: 1040, height: 130 }, {
      fontSize: 49, bold: true, color: C.white, alignment: "center",
    });
    addRule(s, 550, 266, 180);
    addText(s, "A tent.\nA building fund.\nA generator.\nA youth centre.", { left: 220, top: 300, width: 320, height: 220 }, {
      fontSize: 31, bold: true, color: C.mint,
    });
    addText(s, "Every vision returns to the same people,\nwith the same pockets,\nstarting from zero again.", { left: 610, top: 322, width: 470, height: 170 }, {
      fontSize: 30, bold: true, color: C.white,
    });
    addText(s, "The answer is not to give less. It is to make faithful giving build lasting financial power.", { left: 180, top: 560, width: 920, height: 56 }, {
      fontSize: 23, color: C.mint, alignment: "center",
    });
    await addLogo(s, true);
    addSlideNumber(s, 7);
    addNotes(s, [
      "Use the word carefully but directly. Our churches are often forced into a begging posture because each vision begins without reusable capital.",
      "A church raises money for a tent. Then for chairs. Then for a generator. Then for land. Then for a building. Then for a youth centre. The same members are asked again and again, while the previous faithfulness has not become collateral, a credit profile or a shared pool of capital.",
      "This is not an argument against offerings. Giving is worship. It is an argument against a system where faithful giving disappears into isolated transactions and never strengthens the Church’s future borrowing or ownership capacity.",
      "The answer is not to give less. It is to make faithful giving visible, accountable and capable of compounding into financial power.",
    ], [
      `${ASSETS}/social/vision-week/day-01-the-vision.png`,
    ]);
  }

  // 8 — Churpay as infrastructure
  {
    const s = p.slides.add();
    s.background.fill = C.cream;
    addText(s, "CHURPAY IS NOT THE VISION.", { left: 72, top: 58, width: 720, height: 58 }, {
      fontSize: 41, bold: true, color: C.ink,
    });
    addText(s, "IT IS THE INFRASTRUCTURE THAT\nMAKES THE VISION BANKABLE.", { left: 72, top: 119, width: 720, height: 92 }, {
      fontSize: 38, bold: true, color: C.teal,
    });
    addText(s, "Today", { left: 72, top: 264, width: 100, height: 34 }, {
      fontSize: 18, bold: true, color: C.teal,
    });
    addText(s, "giving + records + governance + church operations", { left: 178, top: 255, width: 540, height: 50 }, {
      fontSize: 23, bold: true, color: C.ink,
    });
    addRect(s, { left: 178, top: 326, width: 520, height: 2 }, C.line);
    addText(s, "Creates", { left: 72, top: 360, width: 100, height: 34 }, {
      fontSize: 18, bold: true, color: C.teal,
    });
    addText(s, "a verified financial memory for each church", { left: 178, top: 350, width: 540, height: 52 }, {
      fontSize: 23, bold: true, color: C.ink,
    });
    addRect(s, { left: 178, top: 421, width: 520, height: 2 }, C.line);
    addText(s, "Unlocks", { left: 72, top: 455, width: 100, height: 34 }, {
      fontSize: 18, bold: true, color: C.teal,
    });
    addText(s, "financial readiness + collective evidence + bargaining power", { left: 178, top: 442, width: 540, height: 70 }, {
      fontSize: 23, bold: true, color: C.ink,
    });
    const phones = ["churpay-app-03-funds.png", "churpay-app-04-amount.png", "churpay-app-05-confirm.png"];
    for (let i = 0; i < phones.length; i++) {
      await addImage(
        s,
        path.join(ASSETS, "marketing", phones[i]),
        { left: 770 + i * 150, top: 178 + i * 20, width: 140, height: 365 },
        { fit: "contain", alt: `Churpay giving screen ${i + 1}` },
      );
    }
    addText(s, "With consent, privacy and governance built in.", { left: 72, top: 555, width: 620, height: 40 }, {
      fontSize: 19, italic: true, color: C.stone,
    });
    await addLogo(s, false);
    addSlideNumber(s, 8, C.stone);
    addNotes(s, [
      "This is the pivot: Churpay is not the final vision. The final vision is Christian financial power and ownership.",
      "Churpay’s role today is to connect giving, records, governance and weekly church operations. That work creates something the traditional banking system cannot see: a verified financial memory of the church.",
      "Over time, with proper consent, privacy, governance and regulation, that record can support financial readiness. A church can demonstrate recurring income, governance discipline, reconciliation history, membership participation and project performance.",
      "Across many churches, responsible aggregate evidence can show that the Black Church is not an informal risk to be ignored. It is a large, faithful economic community that deserves products designed around its real rhythms.",
      "The platform makes the Church visible to capital. The long-term institution allows the Church to create and direct capital.",
    ], [
      `${ROOT}/churpay-web/src/App.jsx`,
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ASSETS}/marketing/churpay-app-03-funds.png`,
      `${ASSETS}/marketing/churpay-app-04-amount.png`,
      `${ASSETS}/marketing/churpay-app-05-confirm.png`,
    ]);
  }

  // 9 — The bank vision
  {
    const s = p.slides.add();
    s.background.fill = C.ink;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-06-one-community.png"),
      { left: 0, top: 0, width: 465, height: 720 },
      { fit: "cover", crop: { left: 0.02, top: 0, right: 0.02, bottom: 0 } },
    );
    addRect(s, { left: 420, top: 0, width: 860, height: 720 }, C.ink);
    addText(s, "CHRISTIANITY’S BANK OF TOMORROW\nMUST TURN ONENESS INTO OWNERSHIP.", { left: 510, top: 54, width: 700, height: 112 }, {
      fontSize: 38, bold: true, color: C.white,
    });
    const jobs = [
      ["OWN", "finance church land, buildings and community infrastructure"],
      ["LEND", "support credible churches, ministries and Christian businesses"],
      ["PROTECT", "insure people, property and ministry continuity"],
      ["INVEST", "help families and churches build long-term capital"],
      ["CIRCULATE", "keep Christian value working in Christian communities"],
    ];
    jobs.forEach(([verb, body], i) => {
      const y = 205 + i * 77;
      addText(s, verb, { left: 510, top: y, width: 142, height: 34 }, {
        fontSize: 20, bold: true, color: C.teal,
      });
      addText(s, body, { left: 660, top: y - 4, width: 510, height: 46 }, {
        fontSize: 21, bold: true, color: C.white,
      });
      if (i < jobs.length - 1) addRect(s, { left: 660, top: y + 53, width: 488, height: 1 }, "#31534F");
    });
    addText(s, "A long-term regulated vision—earned through trust, evidence, partnership and responsible governance.", { left: 510, top: 610, width: 680, height: 42 }, {
      fontSize: 17, italic: true, color: C.mint,
    });
    await addLogo(s, true);
    addSlideNumber(s, 9);
    addNotes(s, [
      "Now describe the institution, not the app. Christianity’s bank of tomorrow should turn oneness into ownership.",
      "It should help churches finance land, buildings and community infrastructure. It should lend responsibly to credible ministries and Christian businesses. It should protect families, church property and ministry continuity. It should help believers and churches save and invest for the long term. And it should keep more Christian value circulating inside Christian communities.",
      "This is a long-term regulated vision. Churpay is not claiming to be a bank today. The journey requires evidence, partnerships, capital, governance and the licences required by law.",
      "But every institution begins before its licence. It begins with a community that agrees the institution should exist, creates the foundational behaviour and refuses to keep building alone.",
      "We are not trying to copy someone else’s bank with a Christian logo. We are trying to build financial infrastructure around the real life, mission and stewardship of the Church.",
    ], [
      `${ROOT}/CHURPAY_90_DAY_FIX_PLAN.md`,
      `${ASSETS}/social/vision-week/day-06-one-community.png`,
    ]);
  }

  // 10 — Invitation
  {
    const s = p.slides.add();
    s.background.fill = C.forest;
    await addImage(
      s,
      path.join(ASSETS, "social/vision-week/day-07-join-the-vision.png"),
      { left: 0, top: 0, width: 1280, height: 720 },
      { fit: "cover", crop: { left: 0, top: 0.06, right: 0, bottom: 0 } },
    );
    addRect(s, { left: 0, top: 0, width: 1280, height: 720 }, "#061B19D9");
    await addLogo(s, true, { left: 72, top: 54, width: 170, height: 46 });
    addText(s, "STOP BUILDING ALONE.", { left: 150, top: 148, width: 980, height: 82 }, {
      fontSize: 55, bold: true, color: C.white, alignment: "center",
    });
    addText(s, "Bring your church.\nBuild the record.\nShape the institution.\nOwn the future.", { left: 340, top: 260, width: 600, height: 230 }, {
      fontSize: 35, bold: true, color: C.mint, alignment: "center",
    });
    addRule(s, 548, 520, 184);
    addText(s, "Let the world see what becomes possible when the Church becomes one.", { left: 235, top: 554, width: 810, height: 54 }, {
      fontSize: 24, bold: true, color: C.white, alignment: "center",
    });
    addText(s, "BUILD WITH CHURPAY", { left: 440, top: 628, width: 400, height: 28 }, {
      fontSize: 16, bold: true, color: C.teal, alignment: "center",
    });
    addSlideNumber(s, 10);
    addNotes(s, [
      "Close without returning to a feature list.",
      "“Pastors, the invitation is not simply to download an app. The invitation is to stop building alone.”",
      "Bring your church into the founding community. Build a trustworthy financial record. Help define the governance, safeguards and products. Produce the evidence that proves the Black Church is a bankable community. Then help shape the institution that can turn our shared faithfulness into ownership.",
      "Jesus prayed that the world would see our oneness and believe. Let the world also see churches that no longer approach every vision as beggars, but as one body capable of building, lending, protecting, investing and owning.",
      "Bring your church. Build the record. Shape the institution. Own the future.",
      "Pause, then finish: “Christianity’s bank of tomorrow starts when we stop building alone today.”",
    ], [
      "https://www.biblegateway.com/passage/?search=John+17%3A21&version=NIV",
      `${ASSETS}/social/vision-week/day-07-join-the-vision.png`,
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
