-- What was killed with something fitted, and by whom. Pods and empty ships are left out:
-- they have no fitting to show.
create table killmails (
    id bigint primary key,
    time timestamptz not null,
    -- The victim. A structure has no pilot.
    character_id bigint,
    corporation_id bigint,
    alliance_id bigint,
    -- What zKillboard put on it. Null for what came from the archives, which do not say.
    value double precision,
    ship_type_id integer not null,
    solar_system_id integer not null,
    solo boolean not null,
    -- Packed, see src/items.rs.
    items bytea not null,
    -- Four numbers for each: pilot, corporation, alliance and ship, 0 for none.
    attackers bigint[] not null
);

-- A row is mostly these two, and they shrink to a third. Postgres would only do so past 2 KB.
alter table killmails alter column items set storage main;
alter table killmails alter column items set compression lz4;
alter table killmails alter column attackers set storage main;
alter table killmails alter column attackers set compression lz4;
alter table killmails set (toast_tuple_target = 128);

-- One index for everything a victim is looked up by, and one for the attackers. Both are a
-- fraction of what an index for each column takes.
create index killmails_victim on killmails using gin (
    (array[character_id, corporation_id, alliance_id, ship_type_id::bigint, solar_system_id::bigint])
);
create index killmails_attackers on killmails using gin (attackers);

-- Whether one attacker is all of `one`: pilot, corporation, alliance and ship, null for any.
-- The index only says that somebody was the pilot and somebody flew the ship.
create function any_attacker_is(attackers bigint[], one bigint[]) returns boolean
language plpgsql immutable parallel safe cost 1000 as $$
begin
    for at in 1 .. cardinality(attackers) by 4 loop
        if (one[1] is null or attackers[at] = one[1])
            and (one[2] is null or attackers[at + 1] = one[2])
            and (one[3] is null or attackers[at + 2] = one[3])
            and (one[4] is null or attackers[at + 3] = one[4])
        then
            return true;
        end if;
    end loop;
    return false;
end
$$;

-- The days read from EVE Ref, with how many killmails it had for each: it adds late ones,
-- and a day whose number has changed is read again.
create table imported_days (
    day date primary key,
    killmails integer not null,
    kept integer not null,
    imported_at timestamptz not null default now()
);

create table progress (
    only_row boolean primary key default true check (only_row),
    -- The last killmail read from the live feed.
    feed_sequence bigint,
    feed_updated_at timestamptz,
    -- When the archives had been read to the end for the first time. Nothing is answered
    -- before, since it could not be told from there being no more.
    complete_since timestamptz
);
insert into progress default values;
