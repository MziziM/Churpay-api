-- The link in a "not okay" message, kept encrypted so the portals can also offer it as a WhatsApp message
-- (founder 2026-11-20: "add whatsapp message link too"). token_hash stays the key the church's page is checked against.
alter table church_onboarding_document_asks add column if not exists link_token_encrypted text;
