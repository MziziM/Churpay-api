-- Ratings and "where can we improve" from church pastors and admins, asked for by the sales reps.
--
-- A rep creates one link per church (lead) and sends it by WhatsApp or email. Anyone at the church with the link can
-- answer (the pastor, the administrator, the treasurer), without signing in. Each answer rates the rep and Churpay,
-- says how likely they are to recommend us (0-10), and says where we can improve.
create table if not exists sales_feedback_links (
  id uuid primary key default gen_random_uuid(),
  token text not null unique,                       -- unguessable, in the /f/<token> address
  lead_id uuid not null references sales_leads(id) on delete cascade,
  rep_email text not null,                          -- the lead's owner when the link was made
  created_by text not null,
  created_at timestamptz not null default now()
);

create index if not exists idx_sales_feedback_links_lead on sales_feedback_links (lead_id);

create table if not exists sales_feedback_responses (
  id uuid primary key default gen_random_uuid(),
  link_id uuid not null references sales_feedback_links(id) on delete cascade,
  lead_id uuid not null references sales_leads(id) on delete cascade,
  rep_email text not null,
  role text not null check (role in ('PASTOR', 'ADMIN', 'TREASURER', 'OTHER')),
  name text,
  rep_rating integer check (rep_rating between 1 and 5),
  churpay_rating integer check (churpay_rating between 1 and 5),
  recommend integer check (recommend between 0 and 10),
  improve text,
  went_well text,
  created_at timestamptz not null default now()
);

create index if not exists idx_sales_feedback_responses_lead on sales_feedback_responses (lead_id, created_at desc);
create index if not exists idx_sales_feedback_responses_rep on sales_feedback_responses (lower(rep_email), created_at desc);
