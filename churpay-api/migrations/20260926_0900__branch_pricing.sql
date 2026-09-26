-- Branch pricing (founder 2026-09-26): Growth includes the main branch plus 1, Church+ plus 3; each extra branch
-- is R149 a month (R1,490 a year). Plan invoices carry the extra branches as their own line.
alter table church_subscription_invoices add column if not exists extra_branches integer not null default 0;
alter table church_subscription_invoices add column if not exists branch_addon_cents integer not null default 0;

-- when the owner moves a card subscriber onto the price with its extra branches, the old and new Paystack
-- subscriptions are kept here (the old one is switched off)
create table if not exists church_branch_billing_changes (
  id uuid primary key default gen_random_uuid(),
  church_id uuid not null references churches(id) on delete cascade,
  old_subscription_code text,
  new_subscription_code text,
  old_amount_cents integer,
  new_amount_cents integer,
  extra_branches integer not null default 0,
  actor text,
  created_at timestamptz not null default now()
);
