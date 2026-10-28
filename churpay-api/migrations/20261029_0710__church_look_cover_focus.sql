-- The church drags its cover photo to choose what shows (founder 2026-10-28: "on cover photo can we be allowed to drag
-- it to show what we want"). The point is kept in percent across and down the photo, so every screen (app, portal,
-- give page) shows the same part however wide it is. 50/50 is the middle, as before.
alter table church_looks add column if not exists cover_focus_x smallint not null default 50 check (cover_focus_x between 0 and 100);
alter table church_looks add column if not exists cover_focus_y smallint not null default 50 check (cover_focus_y between 0 and 100);
