alter table church_projects
  add column if not exists image_urls jsonb not null default '[]'::jsonb;

update church_projects
set image_urls = jsonb_build_array(cover_image_url)
where cover_image_url is not null
  and btrim(cover_image_url) <> ''
  and (image_urls is null or jsonb_array_length(image_urls) = 0);
