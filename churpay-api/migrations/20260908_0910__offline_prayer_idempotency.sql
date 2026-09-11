alter table church_prayer_requests add column if not exists client_action_id text;
create unique index if not exists church_prayer_client_action_unique
on church_prayer_requests(church_id, member_pk, client_action_id);
