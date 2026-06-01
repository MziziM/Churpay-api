-- Allow Super compliance review to pause a church's Paystack settlement setup
-- without pretending it is merely disconnected or failed.

alter table churches
  drop constraint if exists churches_paystack_last_connect_status_valid;

alter table churches
  add constraint churches_paystack_last_connect_status_valid
  check (
    paystack_last_connect_status is null
    or paystack_last_connect_status in ('connected', 'failed', 'disconnected', 'paused')
  ) not valid;

alter table churches validate constraint churches_paystack_last_connect_status_valid;
