import test from "node:test";
import assert from "node:assert/strict";
import { formatRand, pressKey, typedToRand } from "../src/money.js";

const type = (keys) => keys.reduce((t, k) => pressKey(t, k), "");

test("amounts show the South African way", () => {
  assert.equal(formatRand(500), "R 500,00");
  assert.equal(formatRand(18450), "R 18 450,00");
  assert.equal(formatRand(12.5), "R 12,50");
  assert.equal(formatRand(0), "R 0,00");
});

test("the comma key starts the cents, with at most two", () => {
  assert.equal(typedToRand(type(["5", "0", "0"])), 500);
  assert.equal(typedToRand(type(["1", "2", ",", "5"])), 12.5);
  assert.equal(type(["1", ",", "2", "5", "9"]), "1,25");
  assert.equal(type([",", "5"]), "0,5");
  assert.equal(type(["1", ",", ","]), "1,");
});

test("leading zeros, backspace and the R50 000 limit", () => {
  assert.equal(type(["0", "0", "7"]), "7");
  assert.equal(type(["5", "0", "back"]), "5");
  assert.equal(type(["5", "0", "0", "0", "0", "1"]), "50000");
});
