-- Links on Purchase (founder 2026-11-10: "can we allow quotes also be links like when team leader wants to buy
-- something from online store then shows the pastor"): the ask can carry the online store's page, and a quote can be
-- a link instead of (or as well as) a file. The pastor opens them in the app.
alter table church_purchase_requests add column if not exists link_url text;
alter table church_purchase_quotes add column if not exists link_url text;
