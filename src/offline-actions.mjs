// A single serialized writer prevents a replay from overwriting newly queued work.
export function createOfflineActionQueue(storage, prefix = "churpay.churchlife.offline.v2") {
  let writer = Promise.resolve();
  const serial = (fn) => {
    const next = writer.then(fn, fn);
    writer = next.catch(() => {});
    return next;
  };
  const key = (owner) => {
    if (!owner?.memberId || !owner?.churchId) throw new Error("Sign in to your church before saving an action.");
    return `${prefix}:${encodeURIComponent(owner.memberId)}:${encodeURIComponent(owner.churchId)}`;
  };
  const read = async (owner) => {
    const raw = await storage.getItem(key(owner));
    const rows = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(rows))
      throw new Error("Saved actions could not be read. Contact support before clearing app data.");
    return rows;
  };
  const save = (owner, rows) => storage.setItem(key(owner), JSON.stringify(rows));
  return {
    legacyStatus: () =>
      serial(async () => {
        const raw = await storage.getItem("churpay.churchlife.offline.queue.v1");
        if (!raw) return { pending: 0 };
        try {
          const rows = JSON.parse(raw);
          return {
            pending: Array.isArray(rows) ? rows.length : null,
            needsRecovery: !Array.isArray(rows) || rows.length > 0,
          };
        } catch {
          return { pending: null, needsRecovery: true };
        }
      }),
    list: (owner) => serial(() => read(owner)),
    enqueue: (owner, item) =>
      serial(async () => {
        const rows = await read(owner);
        const id = item.payload?.clientActionId || `${Date.now()}-${Math.random().toString(36).slice(2)}`;
        if (!rows.some((row) => row.id === id))
          rows.push({
            ...item,
            id,
            owner,
            createdAt: new Date().toISOString(),
            status: "pending",
            payload: { ...item.payload, clientActionId: id },
          });
        await save(owner, rows);
        return rows.length;
      }),
    flush: (owner, send) =>
      serial(async () => {
        const rows = await read(owner);
        let flushed = 0;
        for (const item of [...rows]) {
          try {
            await send(item);
            rows.splice(
              rows.findIndex((row) => row.id === item.id),
              1
            );
            flushed += 1;
          } catch (error) {
            item.status = "needs_help";
            item.error = String(error?.message || "Not accepted. Retry when connected.");
            item.lastAttemptAt = new Date().toISOString();
          }
          // Persist each result so an interrupted replay retains all unfinished work.
          await save(owner, rows);
        }
        return { flushed, pending: rows.length, items: rows };
      }),
  };
}
