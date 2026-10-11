-- A synthetic 3,000-member church for local load checks (scripts/big-church-load.mjs). LOCAL TEST DATABASES ONLY.
--   createdb churpay_load_test && pg_dump postgresql://localhost:5432/churpay_test | psql -q postgresql://localhost:5432/churpay_load_test
--   HASH=$(node -e "import('bcryptjs').then(m=>console.log(m.default.hashSync('LoadTest#2026',10)))")
--   psql postgresql://localhost:5432/churpay_load_test -v ON_ERROR_STOP=1 -v hash="$HASH" -f scripts/big-church-seed.sql
-- Adds 3,000 members, 26 Sundays of check-ins (~60% turnout), a year of gifts (~62,000) and a service dated today.
-- a DO block, not `case … then 1/0`: newer PostgreSQL folds the constant 1/0 at plan time and refused every database
do $$ begin if current_database() not like '%\_test' then raise exception 'refusing: % is not a _test database', current_database(); end if; end $$;
\set church '\'bb9aff20-f3d6-49d3-becc-7ada24fcc347\''
begin;
insert into members (full_name, phone, email, password_hash, role, church_id, organization_id, email_verified, created_at, member_id)
select (array['Thabo','Lerato','Sipho','Nomsa','Bongani','Zanele','Kagiso','Ayanda','Mpho','Naledi','Themba','Palesa'])[1+g%12]||' '||(array['Dlamini','Nkosi','Khumalo','Mokoena','Zulu','Ndlovu','Mahlangu','Sithole','Molefe','Mthembu'])[1+(g/12)%10]||' '||g,
 '+2761'||lpad(g::text,7,'0'), 'load'||g||'@example.test', :'hash', 'member', :church, :church, true, now() - (random()*900||' days')::interval, 'LT'||lpad(g::text,6,'0')
from generate_series(1,3000) g;

insert into church_services (church_id, organization_id, service_name, service_date, starts_at, published)
select :church, :church, 'Sunday service (load)', d::date, d + interval '9 hours', true
from generate_series(date_trunc('week', now()) - interval '1 day' - interval '25 weeks', date_trunc('week', now()) - interval '1 day', interval '1 week') d;

insert into church_checkins (church_id, organization_id, service_id, member_pk, member_id, method, checked_in_at)
select :church, :church, s.id, m.id, m.member_id, 'QR', s.starts_at - interval '20 minutes' + (random()*40||' minutes')::interval
from church_services s join members m on m.church_id = :church and m.member_id like 'LT%'
where s.service_name = 'Sunday service (load)' and random() < 0.6;

create temp table lt_funds as select id, row_number() over () - 1 as n, count(*) over () as c from funds where church_id = :church;
create temp table lt_gifts as
select gen_random_uuid() as pi_id, gen_random_uuid() as tx_id, m.id as member_id, m.full_name, m.email, m.phone,
 (select id from lt_funds f where f.n = (abs(hashtext(m.id::text||w::text)) % f.c)) as fund_id,
 (array[50,100,100,200,200,300,500,500,1000,2000])[1+floor(random()*10)::int]::numeric as amount,
 (date_trunc('week', now()) - interval '1 day' - (w||' weeks')::interval + interval '9 hours 40 minutes' + (random()*20||' minutes')::interval) as at
from members m cross join generate_series(0,51) w
where m.church_id = :church and m.member_id like 'LT%' and random() < 0.4;

insert into payment_intents (id, church_id, organization_id, fund_id, member_id, amount, currency, status, provider, member_name, payer_name, payer_email, payer_phone, payer_type, channel, m_payment_id, platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, paid_at, created_at, updated_at, source)
select pi_id, :church, :church, fund_id, member_id, amount, 'ZAR', 'PAID', 'paystack', full_name, full_name, email, phone, 'member', 'app', 'LT-'||replace(pi_id::text,'-',''), round(2.5+amount*0.01,2), 0.01, 2.5, amount+round(2.5+amount*0.01,2), at, at, at, 'DIRECT_APP' from lt_gifts;

insert into transactions (id, church_id, organization_id, fund_id, member_id, payment_intent_id, amount, currency, status, platform_fee_amount, platform_fee_pct, platform_fee_fixed, amount_gross, payer_name, payer_email, payer_phone, payer_type, reference, channel, provider, created_at, updated_at)
select tx_id, :church, :church, fund_id, member_id, pi_id, amount, 'ZAR', 'PAID', round(2.5+amount*0.01,2), 0.01, 2.5, amount+round(2.5+amount*0.01,2), full_name, email, phone, 'member', 'LT'||upper(substr(replace(tx_id::text,'-',''),1,12)), 'app', 'paystack', at, at from lt_gifts;
insert into church_services (church_id, organization_id, service_name, service_date, starts_at, published)
select :church, :church, 'Load test service today', current_date, now(), true;
commit;
analyze;
select 'members',count(*) from members union all select 'checkins',count(*) from church_checkins union all select 'transactions',count(*) from transactions;
