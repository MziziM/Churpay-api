-- A church stops the Purchase add-on itself (founder 2026-10-28: "can churches cancel it" … "yes add it").
-- It keeps working to the end of the time already paid for; no more invoices or card charges; the card is removed.
alter table church_addons
  add column if not exists stopped_at timestamptz,
  add column if not exists stopped_by uuid references members(id) on delete set null,
  add column if not exists stop_reason text;
