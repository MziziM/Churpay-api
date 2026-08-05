-- Project shop product gallery: retain the legacy cover photo while allowing
-- up to three ordered photos per item.

alter table project_items
  add column if not exists photo_urls jsonb not null default '[]'::jsonb;

update project_items
set photo_urls = jsonb_build_array(photo_url)
where nullif(trim(photo_url), '') is not null
  and jsonb_array_length(photo_urls) = 0;

alter table project_items
  drop constraint if exists project_items_photo_urls_check;

alter table project_items
  add constraint project_items_photo_urls_check
  check (
    jsonb_typeof(photo_urls) = 'array'
    and jsonb_array_length(photo_urls) <= 3
  );
