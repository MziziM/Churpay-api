-- CRM (founder 2026-10-08: "build all"): a follow-up sequence after a demo (each step comes by itself when the one before
-- is done) and the handover checklist once a church signs up (set-up call, training, first giving, 30-day check).
alter table sales_leads add column if not exists sequence text;
alter table sales_leads add column if not exists sequence_step integer not null default 0;
alter table sales_leads add column if not exists handover jsonb not null default '{}'::jsonb;
