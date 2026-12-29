-- Whether a kill was solo is only in the row, and without these every kill of a pilot has to
-- be read to find those that were.
create index if not exists killmails_solo_victim on killmails using gin (
    (array[character_id, corporation_id, alliance_id, ship_type_id::bigint, solar_system_id::bigint])
) where solo;
create index if not exists killmails_solo_attackers on killmails using gin (attackers) where solo;
