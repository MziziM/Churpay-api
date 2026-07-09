-- Connect Churpay Forms submissions to Paystack-backed payment intents.

alter table churpay_form_submissions
  add column if not exists payment_intent_id uuid references payment_intents(id) on delete set null;

create index if not exists idx_churpay_form_submissions_payment_intent
  on churpay_form_submissions (payment_intent_id)
  where payment_intent_id is not null;

do $$
begin
  if exists (
    select 1
    from pg_constraint
    where conname = 'payment_intents_source_check'
      and conrelid = 'payment_intents'::regclass
  ) then
    alter table payment_intents drop constraint payment_intents_source_check;
  end if;
exception
  when undefined_table then
    null;
end
$$;

do $$
begin
  if to_regclass('public.payment_intents') is not null then
    alter table payment_intents
      add constraint payment_intents_source_check
      check (
        source is null
        or source in (
          'DIRECT_APP',
          'PUBLIC_GIVE',
          'SHARE_LINK',
          'CASH',
          'RECURRING',
          'SAVED_CARD',
          'CHURPAY_GROWTH_SUBSCRIPTION',
          'EXTERNAL_GIVE',
          'EVENT_TICKET',
          'ADMIN_MANUAL',
          'ADMIN_STATEMENT_IMPORT',
          'FORM_PAYMENT'
        )
      );
  end if;
exception
  when duplicate_object then
    null;
  when undefined_table then
    null;
end
$$;
