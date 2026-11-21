-- Two more messages to a visitor who said yes (founder 2026-11-21: "add more automatic messages"): one more invite two
-- weeks after the first if they have not come back, and a welcome back the morning after they come a second time.
alter table visitor_followups drop constraint if exists visitor_followups_kind_check;
alter table visitor_followups add constraint visitor_followups_kind_check
  check (kind in ('THANKS', 'SUNDAY_INVITE', 'SECOND_INVITE', 'WELCOME_BACK'));
