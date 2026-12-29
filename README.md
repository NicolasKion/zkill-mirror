# zkill-mirror

A mirror of zKillboard's killmails, for looking up what was fitted: whose, in which ship,
where. zKillboard queues lookups it has not cached, which can take half a minute. This
answers the same addresses in milliseconds.

    /api/losses/characterID/1/shipTypeID/2/
    /api/kills/corporationID/1/solarSystemID/3/page/2/
    /api/solo/characterID/1/

The filters are characterID, corporationID, allianceID, shipTypeID, solarSystemID and page,
in any order and mixed as you like. Answers look like zKillboard's, 200 to a page and 20
pages at most, without the attackers.

What it cannot answer it refuses, so a client can ask zKillboard instead: 400 for a filter it
does not have, 503 until the archives have been read once.

Different from zKillboard:

- Only killmails with something fitted: no pods, no empty ships.
- `totalValue` is only there for what came in live. The archives do not have it.
- No stations (locationID), since the archives do not have those either.

`/api/status` says how far it has got.

## Where it comes from

- The history from [EVE Ref](https://docs.everef.net/datasets/killmails.html)'s daily
  archives, newest day first. Every six hours its totals.json says which days have more.
- New killmails from zKillboard's R2Z2 feed. In production through the server's
  `r2z2-cache`, which KillFeed reads too: the feed's limit is per address.

All of it since 2007 is some 58 million killmails and about 35 GB, and grows by about 2 GB a
year. `ARCHIVES_FROM=2020-01-01` starts later.

## Running it

    ARCHIVES_ENABLED=true ARCHIVES_FROM=2026-12-01 docker compose up --build -d
    curl localhost:5351/api/status

Without those settings it reads nothing from outside.

    docker compose up -d postgres
    cargo test

Production is `compose.prod.yml`, which says what it needs.
