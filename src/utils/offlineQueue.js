// Every operation is serialized per account/church to avoid losing actions queued
// while a previous batch is being replayed. Legacy unowned entries are not replayed.
export function createOfflineQueue(storage, prefix) {
  const locks = new Map();
  const keyFor = (scope) => {
    if (!scope) throw new Error("Sign in to your church before saving an offline action.");
    return `${prefix}.${encodeURIComponent(scope)}`;
  };
  const locked = (scope, work) => {
    const key = keyFor(scope);
    const next = (locks.get(key) || Promise.resolve()).catch(() => {}).then(() => work(key));
    locks.set(key, next);
    next.finally(() => { if (locks.get(key) === next) locks.delete(key); }).catch(() => {});
    return next;
  };
  const read = async (key) => {
    const raw = await storage.getItem(key);
    const rows = raw ? JSON.parse(raw) : [];
    if (!Array.isArray(rows)) throw new Error("Saved actions could not be read. Contact support before clearing this device.");
    return rows;
  };
  return {
    enqueue(scope, item) {
      return locked(scope, async (key) => {
        const rows = await read(key);
        const id = item.id || `${Date.now()}-${Math.random().toString(36).slice(2)}`;
        if (!rows.some(row => row.id === id)) rows.push({ ...item, id, scope, createdAt: new Date().toISOString() });
        await storage.setItem(key, JSON.stringify(rows));
        return rows.length;
      });
    },
    flush(scope, send) {
      return locked(scope, async (key) => {
        const rows = await read(key);
        const pending = [];
        let flushed = 0;
        for (const item of rows) {
          try {
            if (item.scope !== scope) throw new Error("This saved action belongs to another account. Contact support.");
            await send(item);
            flushed += 1;
          } catch (error) {
            pending.push({ ...item, lastError: error?.message || "Submission not confirmed", lastAttemptAt: new Date().toISOString() });
          }
        }
        await storage.setItem(key, JSON.stringify(pending));
        return { flushed, pending: pending.length, error: pending[0]?.lastError || "" };
      });
    },
  };
}
