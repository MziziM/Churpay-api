// Local stand-in for Paystack, for the simulator demo only. Never reachable from outside this Mac.
import http from "node:http";
const PORT = 4020;
const page = ({ amount, cb, cancel, ref }) => `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Test payment page</title>
<style>body{font:17px -apple-system,system-ui;margin:0;background:#F7F8F8;color:#141B22}main{max-width:420px;margin:0 auto;padding:28px 20px}
.card{background:#fff;border-radius:22px;padding:24px;box-shadow:0 12px 40px rgba(20,27,34,.08)}small{color:#525C66;display:block;margin-bottom:6px}
h1{font-size:34px;font-weight:500;margin:0 0 18px;letter-spacing:-.02em}.f{border:1px solid #E8EBEE;border-radius:14px;padding:14px;margin:10px 0;color:#9AA3AD}
a.btn{display:block;text-align:center;background:#087F73;color:#fff;text-decoration:none;border-radius:999px;padding:16px;margin-top:18px;font-weight:500}
a.alt{display:block;text-align:center;color:#525C66;margin-top:14px}.note{font-size:13px;color:#525C66;margin-top:18px;text-align:center}</style>
<main><div class="card"><small>Test payment page · stand-in for Paystack</small><h1>R ${amount}</h1>
<div class="f">4084 0840 8408 4081</div><div class="f">12 / 30 &nbsp;·&nbsp; 408</div>
<a class="btn" href="${cb}">Pay R ${amount}</a><a class="alt" href="${cancel}">Cancel payment</a></div>
<p class="note">Local demo only. No money moves. Reference ${ref}</p></main>`;
http.createServer((req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  if (req.method === "POST" && url.pathname === "/transaction/initialize") {
    let body = ""; req.on("data", (c) => (body += c)); req.on("end", () => {
      let data = {}; try { data = JSON.parse(body || "{}"); } catch {}
      const ref = data.reference || `LOCAL-${Date.now()}`;
      const cb = String(data.callback_url || "");
      const pay = new URL(`http://localhost:${PORT}/pay`);
      pay.searchParams.set("cb", cb); pay.searchParams.set("amount", ((Number(data.amount) || 0) / 100).toFixed(2)); pay.searchParams.set("ref", ref);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ status: true, message: "Authorization URL created", data: { authorization_url: pay.toString(), access_code: "local", reference: ref } }));
    }); return;
  }
  // a saved card charged with no page (recurring and one-tap gifts): it succeeds, as a good card would
  if (req.method === "POST" && url.pathname === "/transaction/charge_authorization") {
    let body = ""; req.on("data", (c) => (body += c)); req.on("end", () => {
      let data = {}; try { data = JSON.parse(body || "{}"); } catch {}
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ status: true, message: "Charge attempted", data: { status: "success", reference: data.reference, amount: data.amount, currency: data.currency || "ZAR", id: Date.now(), paid_at: new Date().toISOString(), metadata: data.metadata || {}, customer: { email: data.email }, authorization: { authorization_code: data.authorization_code, reusable: true, last4: "4081", brand: "visa", card_type: "visa" } } }));
    }); return;
  }
  if (url.pathname === "/pay") {
    const cb = url.searchParams.get("cb") || "";
    const withRef = cb ? `${cb}${cb.includes("?") ? "&" : "?"}reference=${encodeURIComponent(url.searchParams.get("ref") || "")}` : "#";
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(page({ amount: url.searchParams.get("amount"), cb: withRef, cancel: withRef.replace("/paystack/return", "/paystack/cancel"), ref: url.searchParams.get("ref") })); return;
  }
  res.writeHead(200, { "content-type": "application/json" }); res.end(JSON.stringify({ status: true, data: {} }));
}).listen(PORT, "127.0.0.1", () => console.log(`fake paystack on ${PORT}`));
