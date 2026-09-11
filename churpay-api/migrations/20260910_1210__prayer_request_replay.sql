alter table church_prayer_requests add column if not exists client_request_id text;
create unique index if not exists church_prayer_requests_client_request_unique
on church_prayer_requests (church_id, member_pk, client_request_id)
where client_request_id is not null;
