-- Synthetic legacy baseline for isolated tests only. The historical repository
-- starts with ALTER statements and does not include the deployed core DDL.
create extension if not exists pgcrypto;
create table if not exists churches(id uuid primary key default gen_random_uuid(), name text not null, created_at timestamptz default now());
create table if not exists funds(id uuid primary key default gen_random_uuid(), church_id uuid references churches(id), code text, name text, active boolean default true, created_at timestamptz default now());
create table if not exists payment_intents(id uuid primary key default gen_random_uuid(), church_id uuid references churches(id), fund_id uuid references funds(id), member_id uuid, amount numeric(12,2) not null, currency text default 'ZAR', provider text, status text default 'PENDING', m_payment_id text, reference text, metadata jsonb default '{}', created_at timestamptz default now(), updated_at timestamptz default now());
create table if not exists transactions(id uuid primary key default gen_random_uuid(), payment_intent_id uuid references payment_intents(id), church_id uuid references churches(id), fund_id uuid references funds(id), member_id uuid, amount numeric(12,2) not null, currency text default 'ZAR', provider text, status text default 'PAID', reference text, metadata jsonb default '{}', created_at timestamptz default now(), updated_at timestamptz default now());
-- Columns used by the actual legacy payment reads; synthetic baseline only.
alter table payment_intents add column if not exists channel text;
alter table payment_intents add column if not exists member_name text;
alter table payment_intents add column if not exists member_phone text;
alter table payment_intents add column if not exists provider_payment_id text;
alter table payment_intents add column if not exists item_name text;
alter table transactions add column if not exists channel text;
alter table transactions add column if not exists provider_payment_id text;
