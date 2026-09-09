alter table church_household_children
  add column creation_action_id uuid,
  add column creation_fingerprint text;
create unique index household_child_creation_action
  on church_household_children(church_id,parent_member_pk,creation_action_id)
  where creation_action_id is not null;
