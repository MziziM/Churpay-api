-- Project/campaign allocation for gifts. Project totals must count only
-- transactions intentionally assigned to that project, not every gift on a shared fund.

do $$
begin
  if to_regclass('public.transactions') is not null and to_regclass('public.church_projects') is not null then
    alter table transactions
      add column if not exists project_id uuid;

    if not exists (select 1 from pg_constraint where conname = 'transactions_project_id_fkey') then
      alter table transactions
        add constraint transactions_project_id_fkey
        foreign key (project_id) references church_projects(id) on delete set null;
    end if;

    execute 'create index if not exists idx_transactions_project_id on transactions(project_id)';
  end if;

  if to_regclass('public.giving_links') is not null and to_regclass('public.church_projects') is not null then
    alter table giving_links
      add column if not exists project_id uuid;

    if not exists (select 1 from pg_constraint where conname = 'giving_links_project_id_fkey') then
      alter table giving_links
        add constraint giving_links_project_id_fkey
        foreign key (project_id) references church_projects(id) on delete set null;
    end if;

    execute 'create index if not exists idx_giving_links_project_id on giving_links(project_id)';
  end if;
end
$$;
