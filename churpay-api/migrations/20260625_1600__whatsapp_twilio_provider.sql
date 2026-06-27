do $$
begin
  if exists (
    select 1
    from pg_constraint
    where conname = 'church_whatsapp_settings_provider_check'
      and conrelid = 'church_whatsapp_settings'::regclass
  ) then
    alter table church_whatsapp_settings
      drop constraint church_whatsapp_settings_provider_check;
  end if;

  alter table church_whatsapp_settings
    add constraint church_whatsapp_settings_provider_check
    check (provider in ('LOG', 'HTTP', 'TWILIO'));
end $$;
