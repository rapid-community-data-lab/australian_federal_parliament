alter table hansard_transcript
rename column session_room to sitting_room;

alter table hansard_transcript
rename column session_date to sitting_date;

alter table hansard_transcript
add column ph_id text;

update rapid_meta
set value = "2026-10-23"
where key = "transcript_db_version";