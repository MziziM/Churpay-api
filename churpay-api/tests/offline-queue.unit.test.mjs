import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
const source = await readFile(new URL("../../src/utils/offlineQueue.js", import.meta.url), "utf8");
const { createOfflineQueue } = await import(`data:text/javascript;base64,${Buffer.from(source).toString("base64")}`);
const setup = () => {
  const values = new Map();
  const storage = { getItem: async key => values.get(key), setItem: async (key, value) => values.set(key, value) };
  return { values, queue: createOfflineQueue(storage, "queue") };
};

test("permission/network errors retain actions and other accounts cannot replay them", async () => {
  const { queue } = setup();
  await queue.enqueue("a:church", { id: "one", type: "prayer" });
  const result = await queue.flush("a:church", async () => { throw new Error("Forbidden"); });
  assert.deepEqual(result, { flushed: 0, pending: 1, error: "Forbidden" });
  let sent = 0;
  await queue.flush("b:church", async () => { sent++; });
  assert.equal(sent, 0);
  await queue.flush("a:church", async () => { sent++; });
  assert.equal(sent, 1);
});

test("enqueue during replay is retained after the acknowledged batch", async () => {
  const { queue } = setup();
  await queue.enqueue("a:c", { id: "one" });
  let unblock;
  const gate = new Promise(resolve => { unblock = resolve; });
  const flush = queue.flush("a:c", () => gate);
  const enqueue = queue.enqueue("a:c", { id: "two" });
  unblock();
  await Promise.all([flush, enqueue]);
  const seen = [];
  await queue.flush("a:c", async item => { seen.push(item.id); });
  assert.deepEqual(seen, ["two"]);
});

test("corrupt stored work is not silently replaced", async () => {
  const { queue, values } = setup();
  values.set("queue.a", "broken");
  await assert.rejects(queue.enqueue("a", { id: "one" }));
  assert.equal(values.get("queue.a"), "broken");
});
