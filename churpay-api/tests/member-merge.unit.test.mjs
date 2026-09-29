import test from "node:test";
import assert from "node:assert/strict";
import { groupDuplicates, recommendedKeeper, phoneKey } from "../src/member-merge.js";

const p = (id, full_name, phone = null, email = null) => ({ id, full_name, phone, email });

test("same name, phone or email join into one group; strangers stay apart", () => {
  const groups = groupDuplicates([
    p("a", "Lesedi Mokoena", "0821234567"),
    p("b", "Lesedi  mokoena"),
    p("c", "L. Mokoena", "+27 82 123 4567"),
    p("d", "Thabo Nkosi", null, "thabo@example.org"),
    p("e", "T Nkosi", null, "THABO@example.org "),
    p("f", "Someone Else", "0730000000"),
  ]);
  const ids = groups.map((g) => g.people.map((x) => x.id).sort().join(""));
  assert.deepEqual(ids.sort(), ["abc", "de"]);
  assert.deepEqual(groups.find((g) => g.key === "a,b,c").reasons.sort(), ["name", "phone"]);
});

test("the record that uses the app is kept by default, then the one with more giving", () => {
  assert.equal(recommendedKeeper([{ id: "office", giftCount: 9 }, { id: "app", canSignIn: true }]), "app");
  assert.equal(recommendedKeeper([{ id: "a", giftCount: 1 }, { id: "b", giftCount: 4 }]), "b");
});

test("phone numbers compare on their last nine digits", () => {
  assert.equal(phoneKey("+27 82 123 4567"), phoneKey("0821234567"));
  assert.equal(phoneKey("123"), "");
});
