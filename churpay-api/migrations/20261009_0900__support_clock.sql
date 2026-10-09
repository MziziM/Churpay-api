-- Support has a clock (founder 2026-10-09, "build all by batches", batch 1): when Churpay first answered a ticket, so a
-- church waiting over 24 hours turns red on Today. Backfilled from the church-facing conversation.
alter table support_tickets add column if not exists first_response_at timestamptz;
update support_tickets t set first_response_at = u.first
  from (select ticket_id, min(created_at) as first from church_support_updates where author <> 'Church administrator' group by ticket_id) u
  where u.ticket_id = t.id and t.first_response_at is null;
update support_tickets set first_response_at = coalesce(first_response_at, updated_at) where status in ('RESOLVED', 'CLOSED') and first_response_at is null;
create index if not exists support_tickets_open_wait_idx on support_tickets (created_at) where status in ('OPEN', 'PENDING');
