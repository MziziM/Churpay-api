-- Voice testimonies (founder 2026-10-10: "allow member to voice record their testimonies"): the recording is kept
-- with the testimony; the written story may be empty when there is a recording.
alter table church_testimonies add column if not exists audio_mime text;
alter table church_testimonies add column if not exists audio_bytes bytea;
alter table church_testimonies add column if not exists audio_seconds integer;
alter table church_testimonies add column if not exists audio_size integer;
alter table church_testimonies alter column story set default '';
