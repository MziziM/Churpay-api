-- A WhatsApp chat pasted into the CRM (founder 2026-10-13: 'lets add whatsapp received instead adding screen shots coz
-- whatsapp can be copied from whatsapp'): what the rep sent and what the church replied, as text, instead of a screenshot.
-- An array of {from: 'REP' | 'CHURCH', name, at, text}; at is the time as WhatsApp printed it.
alter table sales_activities add column if not exists chat jsonb;
