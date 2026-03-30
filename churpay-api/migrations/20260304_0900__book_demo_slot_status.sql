alter table public_contact_messages
  add column if not exists preferred_date date,
  add column if not exists preferred_time time without time zone,
  add column if not exists timezone text,
  add column if not exists meeting_type text,
  add column if not exists booking_status text;

update public_contact_messages
set booking_status = 'BOOKED'
where source = 'book-demo'
  and booking_status is null;

create index if not exists idx_public_contact_messages_book_demo_slot
  on public_contact_messages (preferred_date, preferred_time, created_at desc)
  where source = 'book-demo';

create unique index if not exists idx_public_contact_messages_book_demo_slot_active
  on public_contact_messages (preferred_date, preferred_time)
  where source = 'book-demo'
    and preferred_date is not null
    and preferred_time is not null
    and upper(coalesce(booking_status, 'BOOKED')) in ('BOOKED', 'CONFIRMED');
