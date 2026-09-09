-- Retire sessions that may have been minted by the old already-verified path.
-- Applying this security fix signs every existing member session out once.
update members set session_version = session_version + 1;
