import assert from "node:assert/strict";
import test from "node:test";
import { buildEventTicketEmail } from "../src/ticket-email.js";

// founder 2026-11-11: the ticket email takes the new look; same words, facts and links
test("ticket email keeps the words, the ticket and one black button", () => {
  const m = buildEventTicketEmail({
    kind: "confirm",
    churchName: "Great Commission <Church>",
    subject: "Ticket confirmation: Youth Camp",
    recipientName: "Lindiwe",
    headline: "Ticket Registration Confirmed",
    intro: "You are registered for Youth Camp.",
    statusPill: "TICKET CONFIRMED",
    details: [["When", "Fri 4 Dec"], ["Venue", ""]],
    notes: ["Show this ticket at the venue for check-in."],
    ticket: { title: "Youth Camp", starts: "Fri 4 Dec", venue: "Dam", type: "General admission", row: "LM", seat: "4", status: "CANCELLED", statusWord: "Cancelled", code: "YC-1", qrImageUrl: "https://x/qr.png", webTicketUrl: "https://t/1" },
    textLines: ["Ticket code: YC-1"],
  });
  assert.equal(m.subject, "Ticket confirmation: Youth Camp");
  assert.ok(m.html.includes("Ticket Registration Confirmed"));
  assert.ok(m.html.includes("Great Commission &lt;Church&gt;"));
  assert.ok(m.html.includes("YC-1") && m.html.includes("https://x/qr.png"));
  assert.ok(!m.html.includes(">Venue<"), "empty rows are left out");
  assert.equal((m.html.match(/background:#121514;"><a /g) || []).length, 1);
  // the ticket button stays; the "Open ChurPay" button, which only opened the website, is gone (founder 2026-12-02)
  assert.ok(m.html.includes("Open web ticket") && !m.html.includes("Open ChurPay"));
  assert.ok(m.text.includes("Ticket code: YC-1") && m.text.includes("When: Fri 4 Dec"));
});
