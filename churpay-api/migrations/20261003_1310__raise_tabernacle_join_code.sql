-- Raise Tabernacle asked for RT-00001 at sign-up. Approval counted the church's own request as already holding the code
-- and gave it RT-00003 (fixed in join-code.js). The founder wants RT-00001: set it, only while no church holds it.
update churches
set join_code = 'RT-00001'
where id = '2c3d86b5-9ce2-4f33-9aec-300869b11a8a'
  and upper(join_code) = 'RT-00003'
  and not exists (select 1 from churches c2 where upper(c2.join_code) = 'RT-00001');

-- the organizations mirror (same id) carries its own copy of the code
update organizations o
set join_code = c.join_code
from churches c
where c.id = o.id and o.id = '2c3d86b5-9ce2-4f33-9aec-300869b11a8a' and o.join_code is distinct from c.join_code;
