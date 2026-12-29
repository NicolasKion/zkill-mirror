//! A killmail: read as EVE writes it, kept, and found again.

use serde::Deserialize;
use sqlx::{PgPool, Postgres, QueryBuilder};
use time::OffsetDateTime;

use crate::items::{Item, pack};

/// How many rows go into one insert.
const BATCH: usize = 1000;
/// Below this are EVE's own characters.
const FIRST_PLAYER: i64 = 4_000_000;
/// Corvettes, which zKillboard does not count as solo kills. Shuttles and pods, which it
/// does not either, have nothing fitted and are not kept.
const CORVETTES: [i32; 14] = [
    588, 596, 601, 606, 615, 617, 1233, 9854, 9858, 9860, 9862, 33079, 33081, 33083,
];
/// Upwell structures, whose help makes it no solo kill.
const STRUCTURES: [i64; 46] = [
    35825, 35826, 35827, 35828, 35829, 35830, 35832, 35833, 35834, 35835, 35836, 35837, 35838,
    35839, 35840, 35841, 35842, 35843, 35844, 35845, 37533, 37534, 37535, 37536, 40340, 45006,
    46363, 46364, 47512, 47513, 47514, 47515, 47516, 49600, 49601, 71116, 71117, 71118, 71119,
    78260, 79172, 81826, 96311, 96312, 96313, 96314,
];

#[derive(Debug, Deserialize)]
pub struct EsiKillmail {
    pub killmail_id: i64,
    #[serde(with = "time::serde::rfc3339")]
    pub killmail_time: OffsetDateTime,
    pub solar_system_id: i32,
    pub victim: Victim,
    #[serde(default)]
    pub attackers: Vec<Attacker>,
}

#[derive(Debug, Deserialize)]
pub struct Victim {
    pub character_id: Option<i64>,
    pub corporation_id: Option<i64>,
    pub alliance_id: Option<i64>,
    pub ship_type_id: i32,
    #[serde(default)]
    pub items: Vec<Item>,
}

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_field_names, reason = "as EVE calls them")]
pub struct Attacker {
    character_id: Option<i64>,
    corporation_id: Option<i64>,
    alliance_id: Option<i64>,
    ship_type_id: Option<i64>,
}

/// What only zKillboard says about a killmail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize)]
pub struct Zkb {
    #[serde(rename = "totalValue")]
    pub total_value: Option<f64>,
    pub solo: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct Killmail {
    pub id: i64,
    pub time: OffsetDateTime,
    pub character_id: Option<i64>,
    pub corporation_id: Option<i64>,
    pub alliance_id: Option<i64>,
    pub value: Option<f64>,
    pub ship_type_id: i32,
    pub solar_system_id: i32,
    pub solo: bool,
    pub items: Vec<u8>,
    #[sqlx(default)]
    pub attackers: Vec<i64>,
}

impl Killmail {
    /// `None` when nothing was fitted.
    pub fn of(esi: &EsiKillmail, zkb: Zkb) -> Option<Killmail> {
        let victim = &esi.victim;
        if !victim.items.iter().any(Item::is_fitted) {
            return None;
        }
        let attackers = esi.attackers.iter().flat_map(|one| {
            [
                one.character_id,
                one.corporation_id,
                one.alliance_id,
                one.ship_type_id,
            ]
            .map(Option::unwrap_or_default)
        });
        Some(Killmail {
            id: esi.killmail_id,
            time: esi.killmail_time,
            character_id: victim.character_id,
            corporation_id: victim.corporation_id,
            alliance_id: victim.alliance_id,
            value: zkb.total_value,
            ship_type_id: victim.ship_type_id,
            solar_system_id: esi.solar_system_id,
            solo: zkb.solo.unwrap_or_else(|| is_solo(esi)),
            items: pack(&victim.items),
            attackers: attackers.collect(),
        })
    }
}

/// What zKillboard calls a solo kill: a ship that one player killed, with or without NPCs.
fn is_solo(esi: &EsiKillmail) -> bool {
    let is_player = |one: &&Attacker| one.character_id.is_some_and(|id| id >= FIRST_PLAYER);
    let by_structure = |one: &Attacker| {
        one.ship_type_id
            .is_some_and(|ship| STRUCTURES.contains(&ship))
    };
    esi.victim.character_id.is_some()
        && !CORVETTES.contains(&esi.victim.ship_type_id)
        && esi.attackers.iter().filter(is_player).count() == 1
        && !esi.attackers.iter().any(by_structure)
}

/// Keep them. One that is there already only gets what zKillboard says, if it lacked that.
pub async fn store(pool: &PgPool, killmails: &[Killmail]) -> sqlx::Result<()> {
    for some in killmails.chunks(BATCH) {
        let mut query = QueryBuilder::<Postgres>::new(
            "insert into killmails (id, time, character_id, corporation_id, alliance_id, value, \
             ship_type_id, solar_system_id, solo, items, attackers) ",
        );
        query.push_values(some, |mut row, one| {
            row.push_bind(one.id)
                .push_bind(one.time)
                .push_bind(one.character_id)
                .push_bind(one.corporation_id)
                .push_bind(one.alliance_id)
                .push_bind(one.value)
                .push_bind(one.ship_type_id)
                .push_bind(one.solar_system_id)
                .push_bind(one.solo)
                .push_bind(&one.items)
                .push_bind(&one.attackers);
        });
        query.push(
            " on conflict (id) do update set value = excluded.value, solo = excluded.solo \
             where killmails.value is null and excluded.value is not null",
        );
        query.build().execute(pool).await?;
    }
    Ok(())
}

/// Which side of a killmail is asked for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Only {
    #[default]
    Losses,
    Kills,
    /// Either side of a solo kill.
    Solo,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    pub only: Only,
    pub character_id: Option<i64>,
    pub corporation_id: Option<i64>,
    pub alliance_id: Option<i64>,
    pub ship_type_id: Option<i64>,
    pub solar_system_id: Option<i64>,
    /// From 1.
    pub page: usize,
}

pub const PER_PAGE: usize = 200;

/// How many ids are searched first, and how much further each step reaches than the last.
const FIRST_STEP: i64 = 50_000;
const FURTHER: i64 = 4;
/// How many ids are one period in the indexes, which have `id / 500000`.
const PERIOD: i64 = 500_000;

const VICTIM: &str = "array[character_id, corporation_id, alliance_id, \
                      ship_type_id::bigint, solar_system_id::bigint] @> ";

impl Filter {
    /// Who one side has to be: pilot, corporation, alliance and ship.
    fn side(&self) -> [Option<i64>; 4] {
        [
            self.character_id,
            self.corporation_id,
            self.alliance_id,
            self.ship_type_id,
        ]
    }

    /// Whether it asks for anything in particular.
    pub fn is_narrow(&self) -> bool {
        self.side().iter().any(Option::is_some) || self.solar_system_id.is_some()
    }

    fn push(&self, query: &mut QueryBuilder<Postgres>) {
        let side: Vec<i64> = self.side().into_iter().flatten().collect();
        let as_attacker = |query: &mut QueryBuilder<Postgres>| {
            query.push("(attackers @> ").push_bind(side.clone());
            if side.len() > 1 {
                query.push(" and any_attacker_is(attackers, ");
                query.push_bind(self.side().to_vec()).push(")");
            }
            query.push(")");
        };
        if let Some(system) = self.solar_system_id {
            query.push(" and ").push(VICTIM).push_bind(vec![system]);
        }
        if self.only == Only::Solo {
            query.push(" and solo");
        }
        if side.is_empty() {
            return;
        }
        query.push(" and (");
        if self.only != Only::Kills {
            query.push(VICTIM).push_bind(side.clone());
        }
        if self.only == Only::Solo {
            query.push(" or ");
        }
        if self.only != Only::Losses {
            as_attacker(query);
        }
        query.push(")");
    }
}

/// How many ids to search next, after `found` in the newest `searched`: no more than twice
/// what the rest should take at that rate. But always as many as so far, so that it is a
/// dozen steps at most, also when there are no more to find.
fn further(step: i64, searched: i64, found: usize, wanted: usize) -> i64 {
    let step = step.saturating_mul(FURTHER);
    let left = i64::try_from(wanted.saturating_sub(found)).unwrap_or(i64::MAX);
    match i64::try_from(found) {
        Ok(found) if found > 0 => {
            let rest = (searched / found).saturating_mul(left.saturating_mul(2));
            step.min(rest.max(searched))
        }
        _ => step,
    }
}

/// The killmails `filter` is about, newest first.
///
/// The indexes are not in any order, and whoever has a million kills would have all of them
/// read for the newest few. So it looks back in steps, each reaching further than the last:
/// that is short for them, and few steps for who has hardly any. The indexes know which
/// period a killmail is from, so a step only reads what is from there.
///
/// Each step is found first and only then put in order. Asked for both at once, Postgres
/// takes some for more common than they are, and walks back through all killmails in order
/// to come across them.
pub async fn find(pool: &PgPool, filter: &Filter) -> sqlx::Result<Vec<Killmail>> {
    let mut read = pool.begin().await?;
    for setting in [
        "set local statement_timeout = '20s'",
        "set local work_mem = '32MB'",
    ] {
        sqlx::query(setting).execute(&mut *read).await?;
    }
    let newest: Option<i64> = sqlx::query_scalar("select max(id) from killmails")
        .fetch_one(&mut *read)
        .await?;
    let wanted = filter.page.max(1) * PER_PAGE;
    let (mut upto, mut step) = (newest.unwrap_or_default(), FIRST_STEP);
    let mut ids: Vec<i64> = Vec::new();
    while upto > 0 && ids.len() < wanted {
        let from = (upto - step).max(0);
        let mut query = QueryBuilder::<Postgres>::new(
            "with found as materialized (select id from killmails where id > ",
        );
        query.push_bind(from).push(" and id <= ").push_bind(upto);
        let periods: Vec<i64> = ((from + 1) / PERIOD..=upto / PERIOD).collect();
        query
            .push(" and id / 500000 = any(")
            .push_bind(periods)
            .push(")");
        filter.push(&mut query);
        query.push(") select id from found order by id desc limit ");
        query.push_bind(i64::try_from(wanted - ids.len()).unwrap_or(i64::MAX));
        ids.extend(
            query
                .build_query_scalar::<i64>()
                .fetch_all(&mut *read)
                .await?,
        );
        upto = from;
        step = further(step, newest.unwrap_or_default() - upto, ids.len(), wanted);
    }
    let page = ids.get(wanted - PER_PAGE..).unwrap_or_default();
    sqlx::query_as(
        "select id, time, character_id, corporation_id, alliance_id, value, ship_type_id, \
         solar_system_id, solo, items from killmails where id = any($1) order by id desc",
    )
    .bind(page)
    .fetch_all(&mut *read)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn solo(ship: i64, attackers: &Value) -> bool {
        let esi = json!({
            "killmail_id": 1, "killmail_time": "2026-12-28T10:20:30Z", "solar_system_id": 1,
            "victim": {"character_id": 90_000_001, "ship_type_id": ship},
            "attackers": attackers,
        });
        is_solo(&serde_json::from_value(esi).expect("a killmail"))
    }

    #[test]
    fn steps_reach_no_further_than_they_have_to() {
        // Nothing yet: ever further.
        assert_eq!(further(50_000, 50_000, 0, 200), 200_000);
        // Half of it in 250,000 ids, so the rest is most likely in as many.
        assert_eq!(further(200_000, 250_000, 100, 200), 500_000);
        assert_eq!(further(50_000, 50_000, 10, 200), 200_000);
        // Even when only one is left to find, which there may not be.
        assert_eq!(further(200_000, 250_000, 199, 200), 250_000);
        let (mut step, mut searched, mut steps) = (FIRST_STEP, FIRST_STEP, 1);
        while searched < 150_000_000 {
            step = further(step, searched, 199, 200);
            searched += step;
            steps += 1;
        }
        assert_eq!(steps, 13);
    }

    #[test]
    fn a_solo_kill_has_one_player_on_it() {
        let pilot = |id: i64| json!({"character_id": id, "ship_type_id": 29990});
        let rat = json!({"corporation_id": 1_000_125, "ship_type_id": 24000});
        assert!(solo(29990, &json!([pilot(90_000_002), rat])));
        assert!(!solo(29990, &json!([pilot(90_000_002), pilot(90_000_003)])));
        assert!(!solo(29990, &json!([rat])));
        assert!(!solo(
            29990,
            &json!([pilot(90_000_002), {"ship_type_id": 35832}])
        ));
        assert!(!solo(601, &json!([pilot(90_000_002)])));
    }
}
