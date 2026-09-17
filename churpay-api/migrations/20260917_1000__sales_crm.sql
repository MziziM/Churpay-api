-- Churpay's own sales pipeline: the churches we are trying to win, who on our side owns each one, and every
-- call, visit and WhatsApp along the way. It lives in the super portal under Growth › CRM.
--
-- A sales rep signs in with a SALES super role. That role is refused by every other super route, so a rep never
-- sees a church's money, documents or members; only the leads they own.
alter table super_admin_credentials
  drop constraint if exists super_admin_credentials_super_role_check;

alter table super_admin_credentials
  add constraint super_admin_credentials_super_role_check
  check (super_role in ('OWNER', 'SUPPORT', 'SALES'));

-- Everyone who can own a lead. The founder gets a row too (earns_commission = false) so "Owner" on a lead is
-- always a name, never a bare email address.
create table if not exists sales_reps (
  id uuid primary key default gen_random_uuid(),
  email text not null,
  full_name text not null,
  phone text,
  active boolean not null default true,
  earns_commission boolean not null default true,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_sales_reps_email
  on sales_reps (lower(email));

create table if not exists sales_leads (
  id uuid primary key default gen_random_uuid(),
  church_name text not null,
  contact_name text,
  contact_role text,                               -- "Senior pastor", "Administrator", "Treasurer"
  phone text,
  email text,
  area text,                                       -- suburb or town: "Tembisa", "Orlando East"
  size_band text,                                  -- SMALL (0-99) | MEDIUM (100-499) | LARGE (500+)

  source text not null default 'OTHER',            -- BOOK_DEMO | WEBSITE | REFERRAL | APP_STORE | CONFERENCE | NETWORK | WALK_IN | OTHER
  source_detail text,                              -- "Grace Family", "Pricing page", "Pastors' breakfast, Soweto"
  interest text not null default 'UNSURE',         -- STARTER | GROWTH | CHURCH_PLUS | UNSURE

  stage text not null default 'NEW',               -- NEW | CONTACTED | DEMO | ONBOARDING | TRIAL | WON | LOST
  next_step text,
  next_step_at timestamptz,
  lost_reason text,

  owner_email text,                                -- null = nobody has picked it up yet; only the owner role sees those

  -- where the lead came from and where it went, so the stage can move by itself
  contact_message_id uuid,                         -- public_contact_messages.id (demo booking or website message)
  onboarding_request_id uuid,                      -- church_onboarding_requests.id once they sign up
  church_id uuid,                                  -- churches.id once approved

  no_answer_count integer not null default 0,
  last_activity_at timestamptz,
  won_at timestamptz,
  lost_at timestamptz,
  created_by text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create unique index if not exists idx_sales_leads_contact_message
  on sales_leads (contact_message_id)
  where contact_message_id is not null;

create index if not exists idx_sales_leads_owner_stage
  on sales_leads (lower(owner_email), stage);

create index if not exists idx_sales_leads_next_step_at
  on sales_leads (next_step_at)
  where stage not in ('WON', 'LOST');

create index if not exists idx_sales_leads_email
  on sales_leads (lower(email))
  where email is not null;

create table if not exists sales_activities (
  id uuid primary key default gen_random_uuid(),
  lead_id uuid not null references sales_leads (id) on delete cascade,
  kind text not null,                              -- CALL | WHATSAPP | VISIT | DEMO | EMAIL | NOTE | STAGE
  outcome text,                                    -- REACHED | NO_ANSWER (calls and WhatsApps only)
  note text,
  actor_email text not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_sales_activities_lead
  on sales_activities (lead_id, created_at desc);
