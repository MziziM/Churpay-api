// Amounts on the card machine. South African style: "R 500,00", and the comma key starts the cents
// (founder rule: a typed comma is cents, never a thousands separator).

export function formatRand(value) {
  const cents = Math.round(Number(value || 0) * 100);
  const sign = cents < 0 ? "-" : "";
  const abs = Math.abs(cents);
  const rands = Math.floor(abs / 100)
    .toString()
    .replace(/\B(?=(\d{3})+(?!\d))/g, " ");
  return `${sign}R ${rands},${String(abs % 100).padStart(2, "0")}`;
}

// The keypad keeps what was typed as text ("500", "12,5") so the screen shows exactly that.
export function pressKey(typed, key, { maxRand = 50000 } = {}) {
  const current = String(typed || "");
  if (key === "back") return current.slice(0, -1);
  if (key === ",") {
    if (current.includes(",")) return current;
    return current ? `${current},` : "0,";
  }
  if (!/^\d$/.test(key)) return current;
  const [whole, cents] = current.split(",");
  if (cents !== undefined && cents.length >= 2) return current;
  if (cents === undefined && whole === "0") return key === "0" ? current : key;
  const next = `${current}${key}`;
  return typedToRand(next) > maxRand ? current : next;
}

export function typedToRand(typed) {
  const [whole, cents = ""] = String(typed || "").split(",");
  const r = Number(whole || 0);
  const c = Number((cents + "00").slice(0, 2));
  if (!Number.isFinite(r) || !Number.isFinite(c)) return 0;
  return Math.round(r * 100 + c) / 100;
}

export function typedToDisplay(typed) {
  return formatRand(typedToRand(typed));
}
