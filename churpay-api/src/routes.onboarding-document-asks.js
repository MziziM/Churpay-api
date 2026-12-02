// "This document is not okay": the owner or support asks a church to send a sign-up document again, and the church
// sends it from the link in the email (founder 2026-11-20). Words, reasons and checks: onboarding-document-asks.js.
import express from "express";
import { db } from "./db.js";
import { sendEmail } from "./email-delivery.js";
import { buildBrandedInfoEmail } from "./email-branding.js";
import {
  ASK_DOCUMENTS, LINK_DAYS, MAX_UPLOADS_PER_DOCUMENT, askCatalogue, askEmailParts, askLink, documentKey, hashToken,
  askWhatsappUrl, newLinkToken, openLinkToken, readAsk, readUpload, sealLinkToken, tokenLooksRight,
} from "./onboarding-document-asks.js";
// the same secret the sign-in tokens use (auth.js): always set on the live servers
const linkSecret = () => process.env.JWT_SECRET || (process.env.NODE_ENV === "production" ? "" : "churpay-dev-insecure-secret-change-me");

const isUuid = (v) => /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(String(v || ""));
const apiBase = () => String(process.env.PUBLIC_BASE_URL || "https://api.churpay.com").trim().replace(/\/+$/, "");
const webBase = () => String(process.env.PUBLIC_WEB_BASE_URL || process.env.WEBSITE_BASE_URL || "https://churpay.com").trim().replace(/\/+$/, "");

const ASK_COLUMNS = `id, document_type as "documentType", reason_code as "reasonCode", reason, note, asked_by as "askedBy",
  asked_at as "askedAt", expires_at as "expiresAt", email_ok as "emailOk", received_at as "receivedAt",
  received_filename as "receivedFilename", replaced_at as "replacedAt"`;

export async function listDocumentAsks(requestId) {
  const rows = await db.manyOrNone(
    `select ${ASK_COLUMNS}, token_hash as "tokenHash", link_token_encrypted as "linkEnc" from church_onboarding_document_asks where request_id = $1 order by asked_at desc limit 60`,
    [requestId]
  );
  // the same message as a WhatsApp link, for asks still waiting on the church (one link can cover several documents)
  const open = rows.filter((r) => !r.receivedAt && !r.replacedAt && r.linkEnc && new Date(r.expiresAt) > new Date());
  const whatsappBy = new Map();
  if (open.length && linkSecret()) {
    const request = await db.oneOrNone(
      `select church_name as "churchName", admin_full_name as "adminFullName", admin_phone as "adminPhone" from church_onboarding_requests where id = $1`,
      [requestId]
    );
    for (const hash of new Set(open.map((r) => r.tokenHash))) {
      const group = open.filter((r) => r.tokenHash === hash);
      const token = openLinkToken(group[0].linkEnc, linkSecret()); // a link that cannot be read is simply not offered
      if (token) whatsappBy.set(hash, askWhatsappUrl({ phone: request?.adminPhone, churchName: request?.churchName, adminFullName: request?.adminFullName, items: group, link: askLink(apiBase(), token) }));
    }
  }
  return rows.map(({ tokenHash, linkEnc, ...r }) => ({
    ...r,
    label: ASK_DOCUMENTS[r.documentType]?.label || r.documentType,
    whatsappUrl: (!r.receivedAt && !r.replacedAt && whatsappBy.get(tokenHash)) || "",
  }));
}

/** Owner and support: the reasons to choose from, what was asked, and the ask itself. */
export function createOnboardingDocumentAsksRouter({ requireSuperAdmin, recordSuperAudit }) {
  const router = express.Router();

  router.get("/church-onboarding/:requestId/document-asks", requireSuperAdmin, async (req, res) => {
    try {
      if (!isUuid(req.params.requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
      return res.json({ catalogue: askCatalogue(), asks: await listDocumentAsks(req.params.requestId) });
    } catch (err) {
      console.error("[super/document-asks] list", err?.message || err);
      return res.status(500).json({ error: "Could not load what was asked." });
    }
  });

  router.post("/church-onboarding/:requestId/document-asks", requireSuperAdmin, async (req, res) => {
    try {
      const requestId = req.params.requestId;
      if (!isUuid(requestId)) return res.status(400).json({ error: "requestId must be a valid UUID" });
      const ask = readAsk(req.body);
      if (ask.error) return res.status(422).json({ error: ask.error });

      const request = await db.oneOrNone(
        `select id, church_name as "churchName", admin_full_name as "adminFullName", admin_email as "adminEmail", admin_phone as "adminPhone"
         from church_onboarding_requests where id = $1`,
        [requestId]
      );
      if (!request) return res.status(404).json({ error: "Onboarding request not found" });
      if (!String(request.adminEmail || "").includes("@")) return res.status(422).json({ error: "This sign-up has no email address to write to." });

      const { token, tokenHash } = newLinkToken();
      const askedBy = String(req.superAdmin?.email || "super-admin").toLowerCase();
      const types = ask.items.map((it) => it.documentType);
      const linkEnc = sealLinkToken(token, linkSecret());
      const whatsappUrl = askWhatsappUrl({ phone: request.adminPhone, churchName: request.churchName, adminFullName: request.adminFullName, items: ask.items, link: askLink(apiBase(), token) });
      await db.tx(async (t) => {
        // a new ask for the same document takes the place of one the church has not answered yet
        await t.none(
          `update church_onboarding_document_asks set replaced_at = now()
           where request_id = $1 and document_type = any($2::text[]) and received_at is null and replaced_at is null`,
          [requestId, types]
        );
        for (const it of ask.items) {
          await t.none(
            `insert into church_onboarding_document_asks (request_id, document_type, reason_code, reason, note, token_hash, asked_by, expires_at, link_token_encrypted)
             values ($1, $2, $3, $4, nullif($5, ''), $6, $7, now() + make_interval(days => $8), $9)`,
            [requestId, it.documentType, it.reasonCode, it.reason, it.note, tokenHash, askedBy, LINK_DAYS, linkEnc]
          );
        }
      });

      let emailOk = false;
      try {
        const mail = buildBrandedInfoEmail({
          ...askEmailParts({ churchName: request.churchName, adminFullName: request.adminFullName, items: ask.items, link: askLink(apiBase(), token) }),
          webBaseUrl: webBase(),
          wide: true,
        });
        const delivery = await sendEmail({ to: request.adminEmail, ...mail });
        // when delivery fails the sender falls back to writing the email to the log: on the live servers that is not "sent"
        emailOk = delivery?.ok !== false && !(process.env.NODE_ENV === "production" && delivery?.provider === "log");
      } catch (err) {
        console.error("[super/document-asks] email failed", err?.message || err);
      }
      await db.none(`update church_onboarding_document_asks set email_ok = $2 where token_hash = $1`, [tokenHash, emailOk]);

      await recordSuperAudit(req, {
        action: "church_onboarding.document_ask",
        targetType: "church_onboarding_request",
        targetId: requestId,
        metadata: { churchName: request.churchName || null, documents: ask.items.map((it) => ({ type: it.documentType, reason: it.reasonCode })), emailOk },
      });

      if (!emailOk) return res.status(502).json({ error: "The email could not be sent. Check the church's email address and try again.", whatsappUrl, asks: await listDocumentAsks(requestId) });
      return res.json({ ok: true, sentTo: request.adminEmail, whatsappUrl, asks: await listDocumentAsks(requestId) });
    } catch (err) {
      console.error("[super/document-asks] ask", err?.message || err, err?.stack);
      return res.status(500).json({ error: "Could not send the message." });
    }
  });

  return router;
}

// ---- the church's side: /f/d/<token> (public/onboarding-documents.html) ----
const publicRouter = express.Router();

async function loadLink(token) {
  if (!tokenLooksRight(token)) return null;
  const rows = await db.manyOrNone(
    `select a.id, a.request_id as "requestId", a.document_type as "documentType", a.reason, a.note, a.uploads,
            a.received_at as "receivedAt", a.received_filename as "receivedFilename", a.replaced_at as "replacedAt",
            (a.expires_at < now()) as expired, r.church_name as "churchName"
     from church_onboarding_document_asks a
     join church_onboarding_requests r on r.id = a.request_id
     where a.token_hash = $1
     order by a.asked_at, a.id`,
    [hashToken(token)]
  );
  return rows.length ? rows : null;
}

const publicItem = (r) => ({
  documentType: r.documentType,
  label: ASK_DOCUMENTS[r.documentType]?.label || "Document",
  reason: r.note ? `${r.reason} ${r.note}` : r.reason,
  received: Boolean(r.receivedAt),
  receivedFilename: r.receivedAt ? r.receivedFilename : null,
  // a newer message asked for this document again: this link no longer takes it
  closed: Boolean(r.replacedAt) && !r.receivedAt,
});

publicRouter.get("/:token", async (req, res) => {
  try {
    const rows = await loadLink(req.params.token);
    if (!rows) return res.status(404).json({ error: "This link is not one of ours. Open the link in the newest email from Churpay." });
    if (rows[0].expired) return res.status(410).json({ error: "This link has expired. Reply to our email and we will send a new one." });
    return res.json({ churchName: rows[0].churchName, items: rows.map(publicItem) });
  } catch (err) {
    console.error("[public/document-asks] load", err?.message || err);
    return res.status(500).json({ error: "We could not open this page. Please try again." });
  }
});

publicRouter.post("/:token/:documentType", async (req, res) => {
  try {
    const rows = await loadLink(req.params.token);
    if (!rows) return res.status(404).json({ error: "This link is not one of ours. Open the link in the newest email from Churpay." });
    if (rows[0].expired) return res.status(410).json({ error: "This link has expired. Reply to our email and we will send a new one." });
    const type = documentKey(req.params.documentType);
    const row = type && rows.find((r) => r.documentType === type);
    if (!row) return res.status(404).json({ error: "This link does not ask for that document." });
    if (row.replacedAt && !row.receivedAt) return res.status(409).json({ error: "We asked for this document again in a newer email. Please use the link in that email." });
    if (row.uploads >= MAX_UPLOADS_PER_DOCUMENT) return res.status(429).json({ error: "This document was sent several times already. Reply to our email if it needs changing again." });

    const doc = readUpload(req.body?.document || req.body, ASK_DOCUMENTS[type].fallbackName);
    if (doc.error) return res.status(422).json({ error: doc.error });

    const [documentColumn, filenameColumn, mimeColumn] = ASK_DOCUMENTS[type].columns;
    await db.tx(async (t) => {
      await t.none(
        `update church_onboarding_requests set ${documentColumn} = $2, ${filenameColumn} = $3, ${mimeColumn} = $4, updated_at = now() where id = $1`,
        [row.requestId, doc.buffer, doc.filename, doc.mime]
      );
      await t.none(
        `update church_onboarding_document_asks set received_at = now(), received_filename = $2, uploads = uploads + 1 where id = $1`,
        [row.id, doc.filename]
      );
    });

    // the people who review sign-ups hear about it once the church has sent the last file it was asked for
    const left = rows.filter((r) => r.id !== row.id && !r.receivedAt && !r.replacedAt).length;
    if (!left && !row.receivedAt) {
      const to = [...new Set([process.env.SUPER_ADMIN_EMAIL, process.env.SUPPORT_EMAIL].map((v) => String(v || "").trim().toLowerCase()).filter(Boolean))];
      const mail = to.length ? buildBrandedInfoEmail({
        subject: `${row.churchName}: new document received`,
        recipientName: "team",
        headline: "A church sent its document",
        intro: `${row.churchName} sent what was asked for. Open the sign-up to look at it.`,
        details: rows.filter((r) => !r.replacedAt || r.receivedAt).map((r) => [ASK_DOCUMENTS[r.documentType]?.label || r.documentType, r.id === row.id ? doc.filename : r.receivedFilename || ""]),
        actionLabel: "Open the owner portal",
        actionUrl: `${apiBase()}/super/portal#churches/onboarding`,
        webBaseUrl: webBase(),
        wide: true,
      }) : null;
      for (const address of to) sendEmail({ to: address, ...mail }).catch((err) => console.error("[public/document-asks] team email failed", err?.message || err));
    }

    return res.json({ ok: true, item: publicItem({ ...row, receivedAt: new Date(), receivedFilename: doc.filename }), left });
  } catch (err) {
    console.error("[public/document-asks] upload", err?.message || err, err?.stack);
    return res.status(500).json({ error: "We could not save the file. Please try again." });
  }
});

export default publicRouter;
