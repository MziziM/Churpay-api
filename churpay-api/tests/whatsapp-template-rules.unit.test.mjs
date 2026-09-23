import test from "node:test";
import assert from "node:assert/strict";
import {
  TEMPLATE_CONVERSATION_TYPES,
  WHATSAPP_CONTENT_TEMPLATE_BODIES,
} from "../src/messaging-twilio.js";

// Meta rejected sales_pipeline_reminder on 2026-09-22 with "Variables can't be at the start or end of the template."
// A rejection costs a round trip through review, so the rule is checked here instead.
test("no WhatsApp template starts or ends with a variable", () => {
  for (const [templateKey, body] of Object.entries(WHATSAPP_CONTENT_TEMPLATE_BODIES)) {
    if (TEMPLATE_CONVERSATION_TYPES[templateKey] === "AUTH") continue; // authentication templates are body "{{1}}"
    const text = String(body).trim();
    assert.equal(/^\{\{/.test(text), false, `${templateKey} starts with a variable`);
    assert.equal(/\}\}[.!?]?$/.test(text), false, `${templateKey} ends with a variable`);
  }
});
