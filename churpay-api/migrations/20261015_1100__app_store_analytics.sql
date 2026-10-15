-- App Store downloads now come from Apple's analytics reports (2026-10-15): each report file is read once.
create table if not exists app_store_report_instances (
  instance_id text primary key,
  processing_date date,
  days int not null default 0,
  read_at timestamptz not null default now()
);

-- the sales reports answered "no sales" for every day and those days were saved as zero; the analytics reports refill them
delete from app_store_daily where store = 'APP_STORE';
delete from app_store_sync where store = 'APP_STORE';
