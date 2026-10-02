-- CRM review fixes (2026-10-02).
--
-- 1. Who owned a lead when. Commission goes to whoever owned the lead when the church's first payment cleared, not
--    whoever owns it when the CRM next looks. Every owner change is kept here by a trigger.
create table if not exists sales_lead_owners (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads (id) on delete cascade,
  owner_email text,                                -- null = nobody had it
  from_at timestamptz not null default now()
);
create index if not exists idx_sales_lead_owners_lead on sales_lead_owners (lead_id, from_at desc);

-- what we know of the past: the current owner since the lead was made
insert into sales_lead_owners (lead_id, owner_email, from_at)
select l.id, lower(l.owner_email), l.created_at
from sales_leads l
where not exists (select 1 from sales_lead_owners h where h.lead_id = l.id);

create or replace function sales_leads_track_owner() returns trigger language plpgsql as $$
begin
  if tg_op = 'INSERT' then
    insert into sales_lead_owners (lead_id, owner_email, from_at) values (new.id, lower(new.owner_email), least(coalesce(new.created_at, now()), now()));
  elsif lower(coalesce(new.owner_email, '')) is distinct from lower(coalesce(old.owner_email, '')) then
    insert into sales_lead_owners (lead_id, owner_email, from_at) values (new.id, lower(new.owner_email), now());
  end if;
  return new;
end $$;

drop trigger if exists trg_sales_leads_track_owner on sales_leads;
create trigger trg_sales_leads_track_owner after insert or update of owner_email on sales_leads
  for each row execute function sales_leads_track_owner();

-- 2. Commission that was taken back (the paying church was refunded). EARNED rows become REVERSED; a row already paid
--    keeps PAID and shows as a minus line in the month it was reversed. NONE = nobody earning owned the lead then.
alter table sales_commissions add column if not exists reversed_at timestamptz;
alter table sales_commissions add column if not exists note text;

-- 3. A rep's phone that saved an entry but never heard back sends it again; the same client_ref is the same entry.
alter table sales_activities add column if not exists client_ref text;
create unique index if not exists idx_sales_activities_client_ref on sales_activities (client_ref) where client_ref is not null;
alter table sales_leads add column if not exists client_ref text;
create unique index if not exists idx_sales_leads_client_ref on sales_leads (client_ref) where client_ref is not null;
