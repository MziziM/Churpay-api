// oBasket Lite, draft 0.3: writes obasket.json for `solidcraft-cli run`.
// Sizes: docs/03_obasket_lite.md envelope (about 300 across, 315 high). NV9 USB+ block is a PLACEHOLDER until the reader is confirmed.
// 0.2 (founder 2026-11-02 'make lighter and add screw and i dont see screen'): 2.2 mm walls, lid screwed to the body,
// screen on the lid, NV9 bracket posts.
// 0.3 (founder 2026-11-03 'make it look like more like basket'): round body that widens to the top, coiled like an
// ilala basket above a plain base, a dished top inside a rolled rim, arched handle over the top.
import { writeFileSync } from "node:fs";

const wall = 2.2;
const split = 290, rimH = 25, H = split + rimH; // body to the deck, then the dish and rim
const r0 = 118, r1 = 140, r2 = 148;             // radius at the floor, at the deck, at the rim
const rz = (z) => r0 + (r1 - r0) * z / split;   // the body's outside radius at height z
const drawerTop = 75, shelf = 2.5;              // cash drawer bay is z 0..75
const weaveFrom = 82;                           // plain base below, woven look above
const nv9 = { x: 95, y: 140, z: 205, cy: 35 };  // vertical, note slot on top, notes fall into the drawer
const coin = { cx: -50, cy: -58, x: 70, y: 40 };
const screen = { cx: 30, cy: -66 };
const qr = { cx: 80, cy: 25 };
const posts = [30, 150, 210, 330].map((a) => [112 * Math.cos(a * Math.PI / 180), 112 * Math.sin(a * Math.PI / 180)]);
const c = [];
const add = (command, params) => c.push({ command, params });

add("parameters.add", { name: "wall", expression: `${wall} mm`, comment: "PC-ABS wall" });
add("material.create", { name: "PC-ABS", density_g_cm3: 1.15, color: "#163a3a" });
add("material.create", { name: "Placeholder", density_g_cm3: 0.001, color: "#f2a93b" });

// ---- Body: round, wider at the top, open top and bottom, shelf over the drawer bay
// wall profile, revolved: plain base, then coils that stand 1.4 mm proud with a 0.6 mm groove between them
const coils = 16, pitch = (split - weaveFrom) / coils, sk = (r, z) => [r, -z]; // XZ sketch: y is world -Z
add("sketch.create", { plane: "XZ", name: "Wall profile" });
add("sketch.line", { points: [sk(r0 - wall, 0), sk(r1 - wall, split), sk(r1 - 0.6, split)] });
for (let k = 0; k < coils; k++) {
  const zt = split - k * pitch, zb = zt - pitch, zm = zt - pitch / 2;
  add("sketch.arc.three_point", { start: sk(rz(zt) - 0.6, zt), end: sk(rz(zb) - 0.6, zb), through: sk(rz(zm) + 1.4, zm) });
}
add("sketch.line", { points: [sk(rz(weaveFrom) - 0.6, weaveFrom), sk(rz(weaveFrom), weaveFrom), sk(r0, 0), sk(r0 - wall, 0)] });
add("sketch.finish", {});
add("solid.revolve", { sketch: "Wall profile", axis: "Z", body_name: "Body" });
add("solid.cylinder", { base: [0, 0, drawerTop], radius: rz(drawerTop) - wall + 0.5, height: shelf, operation: "join", targets: ["Body"] });
// shelf openings: the note reader drops through, the coin chute empties here
add("solid.box", { center: [0, nv9.cy, drawerTop], length: nv9.x + 2, width: nv9.y + 2, height: 10, operation: "cut", targets: ["Body"] });
add("solid.box", { center: [coin.cx, coin.cy, drawerTop], length: coin.x, width: coin.y, height: 10, operation: "cut", targets: ["Body"] });
add("solid.torus", { center: [0, 0, 3], major: r0, minor: 3, operation: "join", targets: ["Body"] }); // foot ring
// front opening for the locked cash drawer
add("solid.box", { center: [0, -125, 38], length: 170, width: 40, height: 64, operation: "cut", targets: ["Body"] });
// screw posts for the lid (M3 self-tapping, 2.5 mm pilot hole)
for (const [x, y] of posts) add("plastic.boss", { body: "Body", position: [x, y, drawerTop + shelf], diameter: 10, height: split - drawerTop - shelf, hole_diameter: 2.5, hole_depth: 20 });
// note reader bracket posts
for (const x of [-56, 56]) for (const y of [nv9.cy - 45, nv9.cy + 45]) add("plastic.boss", { body: "Body", position: [x, y, drawerTop + shelf], diameter: 9, height: 12, hole_diameter: 2.5 });

// ---- Lid: a shallow dish (coins land in it) inside a rolled rim; deck carries the screen, note slot, QR, LED ring
add("solid.cone", { base: [0, 0, split], radius: r1, top_radius: r2, height: rimH, body_name: "Lid" });
add("solid.shell", { body: "Lid", faces: [[0, 0, H]], thickness: "wall", direction: "inside" });
add("solid.torus", { center: [0, 0, H], major: r2 - 1, minor: 5, operation: "join", targets: ["Lid"] });
const deckTop = split + wall;
add("solid.cylinder", { base: [0, 0, deckTop - 1], radius: 130, height: 2, operation: "cut", targets: ["Lid"] }); // LED ring groove, 3 mm wide
add("solid.cylinder", { base: [0, 0, deckTop - 1], radius: 127, height: 1, operation: "join", targets: ["Lid"] });
add("solid.box", { center: [coin.cx, coin.cy, deckTop], length: coin.x, width: coin.y, height: 10, operation: "cut", targets: ["Lid"] });
add("solid.box", { center: [0, nv9.cy, deckTop], length: 90, width: 8, height: 10, operation: "cut", targets: ["Lid"] });
add("solid.box", { center: [qr.cx, qr.cy, deckTop], length: 40, width: 30, height: 10, operation: "cut", targets: ["Lid"] });
add("solid.box", { center: [screen.cx, screen.cy, deckTop], length: 88, width: 62, height: 2, operation: "cut", targets: ["Lid"] }); // bezel recess 1 mm
add("solid.box", { center: [screen.cx, screen.cy, deckTop], length: 76, width: 50, height: 10, operation: "cut", targets: ["Lid"] });  // 3.5" screen window
for (const [x, y] of posts) add("solid.cylinder", { base: [x, y, split - 1], diameter: 3.4, height: 5, operation: "cut", targets: ["Lid"] });
// handle lugs on the outside of the dish
for (const s of [-1, 1]) add("solid.cylinder", { base: [s * 141, 0, 300], axis: [s, 0, 0], radius: 8, height: 14, operation: "join", targets: ["Lid"] });
// coin chute under the opening, down to the drawer
add("solid.box", { center: [coin.cx, coin.cy, (deckTop + drawerTop + shelf) / 2], length: coin.x, width: coin.y, height: deckTop - drawerTop - shelf, body_name: "Coin chute" }); // runs up through the deck so the join overlaps
add("solid.shell", { body: "Coin chute", faces: [[coin.cx, coin.cy, deckTop], [coin.cx, coin.cy, drawerTop + shelf]], thickness: 1.8, direction: "inside" });
add("solid.combine", { target: "Lid", tools: ["Coin chute"], operation: "join" });

// ---- Handle: hollow aluminium arch over the top, pinned to the lugs
add("sketch.create", { plane: "XZ", name: "Handle path" }); // sketch y is world -Z on XZ
add("sketch.line", { points: [[-165, -290], [-165, -300]] });
add("sketch.arc.three_point", { start: [-165, -300], end: [165, -300], through: [0, -465] });
add("sketch.line", { points: [[165, -300], [165, -290]] });
add("sketch.finish", {});
add("solid.pipe", { path_sketch: "Handle path", path: ["l1", "a1", "l2"], diameter: 20, wall: 1.5, body_name: "Handle" });

// ---- Screws (steel): 4 x M3 x 12 deck to body posts, 2 x M4 handle pivots
const screws = [];
for (const [i, [x, y]] of posts.entries()) {
  const n = `Screw M3 ${i + 1}`; screws.push(n);
  add("solid.cylinder", { base: [x, y, deckTop], diameter: 5.5, height: 2, operation: "new", body_name: n });
  add("solid.cylinder", { base: [x, y, deckTop - 12], diameter: 3, height: 12, operation: "join", targets: [n] });
}
for (const [i, s] of [-1, 1].entries()) {
  const n = `Screw M4 handle ${i + 1}`; screws.push(n);
  add("solid.cylinder", { base: [s * 175, 0, 300], axis: [s, 0, 0], diameter: 7, height: 3, operation: "new", body_name: n });
  add("solid.cylinder", { base: [s * 175, 0, 300], axis: [-s, 0, 0], diameter: 4, height: 30, operation: "join", targets: [n] });
}

// ---- Cash drawer: rounded tray with a curved front that fills the opening
add("solid.cylinder", { base: [0, 0, 7], radius: 113, height: 62, operation: "new", body_name: "Cash drawer" });
add("solid.box", { center: [0, 0, 38], length: 168, width: 300, height: 70, operation: "intersect", targets: ["Cash drawer"] });
add("solid.shell", { body: "Cash drawer", faces: [[0, 0, 69]], thickness: 2.5, direction: "inside" });
add("solid.box", { center: [0, -125, 38], length: 170, width: 30, height: 64, operation: "new", body_name: "Drawer front" });
add("solid.cone", { base: [0, 0, 0], radius: r0, top_radius: r1, height: split, operation: "intersect", targets: ["Drawer front"] });
add("solid.cone", { base: [0, 0, 0], radius: r0 - 6, top_radius: r1 - 6, height: split, operation: "cut", targets: ["Drawer front"] });
add("solid.combine", { target: "Cash drawer", tools: ["Drawer front"], operation: "join" });
add("solid.cylinder", { base: [0, -112, 38], axis: [0, -1, 0], radius: 9.5, height: 12, operation: "new", body_name: "Cam lock" });

// ---- Inside parts
add("solid.box", { center: [screen.cx, screen.cy, deckTop - 0.5], length: 86, width: 60, height: 1, operation: "new", body_name: "Screen glass" });
add("solid.box", { center: [screen.cx, screen.cy, split - 3], length: 85, width: 56, height: 6, operation: "new", body_name: "3.5in touchscreen (placeholder)" });
add("solid.box", { center: [0, nv9.cy, split - nv9.z / 2], length: nv9.x, width: nv9.y, height: nv9.z, operation: "new", body_name: "NV9 note reader (placeholder)" });
add("solid.box", { center: [-69.5, 50, 190], length: 25, width: 60, height: 100, operation: "new", body_name: "Battery (placeholder)" });
add("solid.box", { center: [85, -20, 220], length: 8, width: 100, height: 70, operation: "new", body_name: "ESP32 + LTE board (placeholder)" });

add("material.assign", { bodies: ["Body", "Lid", "Cash drawer"], material: "PC-ABS" });
add("material.assign", { bodies: ["Handle"], material: "Aluminum" });
add("material.assign", { bodies: [...screws, "Cam lock"], material: "Steel" });
add("material.assign", { bodies: ["3.5in touchscreen (placeholder)", "NV9 note reader (placeholder)", "Battery (placeholder)", "ESP32 + LTE board (placeholder)"], material: "Placeholder" });

writeFileSync(new URL("./obasket.json", import.meta.url), JSON.stringify({ commands: c }, null, 2));
console.log(c.length, "commands");
