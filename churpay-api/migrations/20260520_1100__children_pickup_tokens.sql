-- ChurPay Growth: QR pickup tokens for Children's Church check-ins.

do $$
begin
  if to_regclass('public.church_children_checkins') is not null then
    alter table church_children_checkins
      add column if not exists pickup_token text;

    alter table church_children_checkins
      add column if not exists pickup_token_qr_payload text;

    alter table church_children_checkins
      add column if not exists picked_up_token_used_at timestamptz;

    alter table church_children_checkins
      add column if not exists picked_up_verified_by uuid references members(id) on delete set null;
  end if;
end $$;

create unique index if not exists idx_church_children_checkins_pickup_token_unique
  on church_children_checkins (church_id, pickup_token)
  where pickup_token is not null;
