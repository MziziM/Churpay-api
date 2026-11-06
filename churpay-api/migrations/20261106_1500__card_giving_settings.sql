-- Card giving per church (founder 2026-11-06: "we going to do this today"). The owner switches card giving on for a
-- church in Owner › Growth › Card giving, with the church's WAPPoint merchant number. Every WAPPoint payment notice must
-- come from that merchant number, so money paid to one church's WAPPoint account can never be recorded for another.
create table if not exists church_card_giving_settings (
  church_id uuid primary key references churches(id) on delete cascade,
  enabled boolean not null default false,
  merchant_no text,
  updated_by text,
  updated_at timestamptz not null default now(),
  constraint church_card_giving_merchant_no_format check (merchant_no is null or merchant_no ~ '^[0-9A-Za-z-]{4,32}$')
);
