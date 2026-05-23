-- Paystack subaccounts let each church settle donations to its own bank account.

alter table churches
  add column if not exists payment_provider text not null default 'payfast',
  add column if not exists paystack_subaccount_code text,
  add column if not exists paystack_connected boolean not null default false,
  add column if not exists paystack_connected_at timestamptz,
  add column if not exists paystack_last_connect_attempt_at timestamptz,
  add column if not exists paystack_last_connect_status text,
  add column if not exists paystack_last_connect_error text,
  add column if not exists paystack_settlement_bank text,
  add column if not exists paystack_account_last4 text,
  add column if not exists paystack_account_name text,
  add column if not exists paystack_disconnected_at timestamptz;

create index if not exists idx_churches_payment_provider
  on churches (payment_provider);

create index if not exists idx_churches_paystack_connected
  on churches (paystack_connected, paystack_connected_at desc);

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'churches_payment_provider_check'
      and conrelid = 'churches'::regclass
  ) then
    alter table churches
      add constraint churches_payment_provider_check
      check (payment_provider in ('payfast', 'paystack', 'peach', 'ozow')) not valid;
  end if;
exception
  when undefined_table then
    null;
end
$$;

alter table churches validate constraint churches_payment_provider_check;

do $$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'churches_paystack_last_connect_status_valid'
      and conrelid = 'churches'::regclass
  ) then
    alter table churches
      add constraint churches_paystack_last_connect_status_valid
      check (
        paystack_last_connect_status is null
        or paystack_last_connect_status in ('connected', 'failed', 'disconnected')
      ) not valid;
  end if;
exception
  when undefined_table then
    null;
end
$$;

alter table churches validate constraint churches_paystack_last_connect_status_valid;
