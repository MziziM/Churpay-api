-- Purchase add-on with a free month (founder 2026-10-27: "add it as add on but allow free trial for a month").
-- A Growth church starts the free month itself; keeping Purchase issues a Churpay invoice (kind ADDON, R199 a month or
-- R1 990 a year) that renews before the paid time ends. Church+ keeps Purchase included.
alter table church_addons drop constraint if exists church_addons_status_check;
alter table church_addons add constraint church_addons_status_check check (status in ('REQUESTED', 'TRIAL', 'ACTIVE', 'ENDED'));
alter table church_addons
  add column if not exists trial_started_at timestamptz,
  add column if not exists trial_ends_at timestamptz,
  add column if not exists trial_reminded_at timestamptz,
  add column if not exists paid_until timestamptz,
  add column if not exists grace_until timestamptz,
  add column if not exists owner_granted boolean not null default false;
-- the owner's earlier "switch it on" stays on without an invoice
update church_addons set owner_granted = true where status = 'ACTIVE' and set_by is not null;

alter table church_subscription_invoices drop constraint if exists church_subscription_invoices_kind_valid;
alter table church_subscription_invoices add constraint church_subscription_invoices_kind_valid check (kind in ('PLAN', 'MESSAGE_PACK', 'ADDON'));
