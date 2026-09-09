alter table support_tickets add column if not exists church_visible boolean not null default false;
alter table support_tickets add column if not exists requester_member_id uuid references members(id) on delete set null;
alter table support_tickets add column if not exists escalated_at timestamptz;
alter table support_tickets add column if not exists version integer not null default 1;
create table church_support_updates(id uuid primary key default gen_random_uuid(),ticket_id uuid not null references support_tickets(id) on delete cascade,author text not null,body text not null,created_at timestamptz not null default now());
create or replace function readiness_support_version() returns trigger language plpgsql as $$begin new.version:=old.version+1;return new;end;$$;
create trigger readiness_support_version before update on support_tickets for each row execute function readiness_support_version();
create table church_activation_reviews(church_id uuid not null references churches(id) on delete cascade,item_key text not null,owner_member_id uuid references members(id),evidence text not null,reviewed_by uuid references members(id),reviewed_at timestamptz not null default now(),version integer not null default 1,primary key(church_id,item_key));
