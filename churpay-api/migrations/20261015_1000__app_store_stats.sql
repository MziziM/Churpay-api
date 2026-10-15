-- App downloads from the two stores, one row a day each (founder 2026-10-15: 'can i get stats of people downloading
-- app' → 'build app card'). Filled from Google Play's install reports and App Store Connect's sales reports.
create table if not exists app_store_daily (
  day date not null,
  store text not null check (store in ('PLAY', 'APP_STORE')),
  downloads int not null default 0,      -- first installs on a device (Play) / first downloads (Apple)
  redownloads int not null default 0,    -- Apple: the same Apple ID downloading again
  updates int not null default 0,
  uninstalls int not null default 0,     -- Play only
  active_devices int,                    -- Play only: devices with the app installed that day
  fetched_at timestamptz not null default now(),
  primary key (day, store)
);

-- when each store was last read, and what went wrong if it failed
create table if not exists app_store_sync (
  store text primary key check (store in ('PLAY', 'APP_STORE')),
  last_try_at timestamptz,
  last_ok_at timestamptz,
  last_error text
);
