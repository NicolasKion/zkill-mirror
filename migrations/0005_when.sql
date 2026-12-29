-- The same two indexes, now also with when it was: ids go up with time, and this is which
-- half million one is in. A search of some period then finds what is from that period, and
-- not all that somebody ever killed, most of which is thrown away again.
create extension if not exists btree_gin;
create index if not exists killmails_victim_when on killmails using gin (
    (array[character_id, corporation_id, alliance_id, ship_type_id::bigint, solar_system_id::bigint]),
    (id / 500000)
);
create index if not exists killmails_attackers_when on killmails using gin (attackers, (id / 500000));
drop index killmails_victim;
drop index killmails_attackers;
