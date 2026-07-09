-- Super Admin review controls for standalone Churpay Forms organizers.

alter table if exists churpay_form_organizers
  add column if not exists reviewed_by text,
  add column if not exists reviewed_at timestamptz,
  add column if not exists risk_level text not null default 'MEDIUM',
  add column if not exists payout_status text not null default 'REVIEW_REQUIRED',
  add column if not exists review_required_controls jsonb not null default '[]'::jsonb;

do $$
begin
  if to_regclass('public.churpay_form_organizers') is not null then
    update churpay_form_organizers
    set
      payout_status = case
        when status = 'APPROVED' then 'READY'
        when status = 'PAUSED' then 'PAUSED'
        when status = 'REJECTED' then 'REJECTED'
        else coalesce(nullif(payout_status, ''), 'REVIEW_REQUIRED')
      end,
      risk_level = coalesce(nullif(risk_level, ''), 'MEDIUM'),
      review_required_controls = coalesce(review_required_controls, '[]'::jsonb);
  end if;
end $$;

do $$
begin
  if to_regclass('public.churpay_form_organizers') is not null
     and not exists (
       select 1
       from pg_constraint
       where conname = 'churpay_form_organizers_risk_level_valid'
     ) then
    alter table churpay_form_organizers
      add constraint churpay_form_organizers_risk_level_valid
      check (risk_level in ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL'));
  end if;
end $$;

do $$
begin
  if to_regclass('public.churpay_form_organizers') is not null
     and not exists (
       select 1
       from pg_constraint
       where conname = 'churpay_form_organizers_payout_status_valid'
     ) then
    alter table churpay_form_organizers
      add constraint churpay_form_organizers_payout_status_valid
      check (payout_status in ('REVIEW_REQUIRED', 'READY', 'PAUSED', 'REJECTED'));
  end if;
end $$;

create table if not exists churpay_form_organizer_audit_logs (
  id uuid primary key default gen_random_uuid(),
  organizer_id uuid not null references churpay_form_organizers(id) on delete cascade,
  action text not null,
  from_status text,
  to_status text,
  actor_email text,
  note text,
  before_data jsonb not null default '{}'::jsonb,
  after_data jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);

create index if not exists idx_churpay_form_organizer_audit_logs_organizer
  on churpay_form_organizer_audit_logs (organizer_id, created_at desc);

create index if not exists idx_churpay_form_organizers_review_queue
  on churpay_form_organizers (status, payout_status, risk_level, created_at desc);
