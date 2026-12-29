//! The mirror as a whole, on a database of its own (`TEST_DATABASE_URL`), with EVE Ref and
//! the feed played by a server on a local port.
#![allow(clippy::unreadable_literal, reason = "ids are written as EVE does")]

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode, Uri};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use sqlx::PgPool;
use time::macros::date;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;
use zkill_mirror::source::Source;
use zkill_mirror::{api, archive, connect, feed};

type Files = Arc<Mutex<HashMap<String, Vec<u8>>>>;

struct World {
    pool: PgPool,
    files: Files,
    source: Source,
}

async fn world() -> World {
    let url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://mirror:mirror@127.0.0.1:5451/mirror_test".into());
    let (server, name) = url.rsplit_once('/').expect("a database's address");
    let admin = PgPool::connect(&format!("{server}/postgres"))
        .await
        .expect("postgres runs");
    // There already, after the first test.
    let create = format!("create database {name}");
    sqlx::query(sqlx::AssertSqlSafe(create))
        .execute(&admin)
        .await
        .ok();
    let pool = connect(&url).await.expect("migrates");
    sqlx::query("truncate killmails, imported_days")
        .execute(&pool)
        .await
        .expect("empties");

    sqlx::query("update progress set feed_sequence = null, complete_since = null")
        .execute(&pool)
        .await
        .expect("starts over");

    let files = Files::default();
    let serve = |State(files): State<Files>, uri: Uri| async move {
        let found = files.lock().unwrap().get(uri.path()).cloned();
        found.ok_or(StatusCode::NOT_FOUND)
    };
    let app = Router::new().fallback(serve).with_state(Arc::clone(&files));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let source = Source::new(
        &format!("{base}/archives"),
        &format!("{base}/feed/"),
        "test",
    )
    .unwrap();
    World {
        pool,
        files,
        source,
    }
}

impl World {
    fn put(&self, path: &str, body: impl Into<Vec<u8>>) {
        self.files.lock().unwrap().insert(path.into(), body.into());
    }

    async fn catch_up(&self) -> usize {
        let stop = CancellationToken::new();
        archive::catch_up(&self.pool, &self.source, date!(2007 - 01 - 01), &stop)
            .await
            .expect("reads the counts")
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        let request = Request::get(path).body(Body::empty()).unwrap();
        let answer = api::router(self.pool.clone())
            .oneshot(request)
            .await
            .unwrap();
        let status = answer.status();
        let body = answer.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or_default())
    }

    async fn ids(&self, path: &str) -> Vec<i64> {
        let (status, found) = self.get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {found}");
        let found = found.as_array().expect("a list").iter();
        found
            .map(|one| one["killmail_id"].as_i64().unwrap())
            .collect()
    }
}

fn killmail(id: i64, pilot: i64, ship: i64) -> Value {
    json!({
        "killmail_id": id,
        "killmail_time": "2026-12-28T10:20:30Z",
        "solar_system_id": 31000001,
        "attackers": [{"character_id": 90000050, "corporation_id": 98000050, "ship_type_id": 621}],
        "victim": {
            "character_id": pilot,
            "corporation_id": 98000001,
            "damage_taken": 5000,
            "ship_type_id": ship,
            "items": [
                {"flag": 27, "item_type_id": 2410, "quantity_destroyed": 1, "singleton": 0},
                {"flag": 5, "item_type_id": 209, "quantity_dropped": 5000, "singleton": 0},
            ],
        },
    })
}

/// A day as EVE Ref packs it: two bzip2 streams, one after the other.
fn day(killmails: &[Value]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for one in killmails {
        let text = one.to_string();
        let mut header = tar::Header::new_gnu();
        header.set_size(text.len() as u64);
        header.set_mode(0o644);
        let name = format!("killmails/{}.json", one["killmail_id"]);
        tar.append_data(&mut header, name, text.as_bytes()).unwrap();
    }
    let tar = tar.into_inner().unwrap();
    let mut out = Vec::new();
    for half in [&tar[..tar.len() / 2], &tar[tar.len() / 2..]] {
        let mut stream = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
        stream.write_all(half).unwrap();
        out.extend(stream.finish().unwrap());
    }
    out
}

const LAST: &str = "/archives/2026/killmails-2026-12-28.tar.bz2";

#[tokio::test]
async fn a_day_is_mirrored_and_answered_as_zkillboard_does() {
    let world = world().await;
    let mut pod = killmail(3, 7, 670);
    pod["victim"]["items"] = json!([]);
    let mut structure = killmail(4, 7, 35832);
    structure["victim"]
        .as_object_mut()
        .unwrap()
        .remove("character_id");
    let broken = json!({"killmail_id": 5});
    world.put("/archives/totals.json", r#"{"20261228": 5}"#);
    world.put(
        LAST,
        day(&[
            killmail(1, 7, 29990),
            killmail(2, 7, 22456),
            pod,
            structure,
            broken,
        ]),
    );
    assert_eq!(world.catch_up().await, 1);

    let (status, found) = world
        .get("/api/losses/characterID/7/shipTypeID/29990/")
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        found,
        json!([{
            "killmail_id": 1,
            "killmail_time": "2026-12-28T10:20:30Z",
            "solar_system_id": 31000001,
            "victim": {
                "character_id": 7,
                "corporation_id": 98000001,
                "ship_type_id": 29990,
                "items": [
                    {"flag": 27, "item_type_id": 2410, "quantity_destroyed": 1},
                    {"flag": 5, "item_type_id": 209, "quantity_dropped": 5000},
                ],
            },
            "zkb": {"solo": true},
        }])
    );
    // Newest first, without the pod.
    assert_eq!(world.ids("/api/losses/characterID/7/").await, [2, 1]);
    // The structure has no pilot, but a corporation.
    assert_eq!(
        world.ids("/api/losses/corporationID/98000001/").await,
        [4, 2, 1]
    );
    assert_eq!(
        world
            .ids("/api/losses/corporationID/98000001/shipTypeID/22456/")
            .await,
        [2]
    );
    assert_eq!(
        world.ids("/api/losses/characterID/7/page/2/").await,
        [0i64; 0]
    );
    assert_eq!(world.ids("/api/losses/characterID/8/").await, [0i64; 0]);
    let (status, _) = world.get("/api/losses/regionID/7/").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (_, status) = world.get("/api/status").await;
    assert_eq!(
        (&status["killmails"], &status["days"]),
        (&json!(3), &json!(1))
    );
}

#[tokio::test]
async fn kills_are_of_one_attacker_and_solo_of_either_side() {
    let world = world().await;
    let mut fleet = killmail(1, 7, 22456);
    fleet["attackers"] = json!([
        {"character_id": 90000011, "corporation_id": 98000011, "ship_type_id": 621},
        {"character_id": 90000012, "corporation_id": 98000011, "ship_type_id": 29990},
    ]);
    let mut elsewhere = killmail(3, 90000012, 29990);
    elsewhere["solar_system_id"] = json!(30000142);
    world.put("/archives/totals.json", r#"{"20261228": 3}"#);
    // The second and the third are solo, by 90000050 in a Caracal.
    world.put(LAST, day(&[fleet, killmail(2, 8, 22456), elsewhere]));
    world.catch_up().await;

    assert_eq!(world.ids("/api/kills/characterID/90000012/").await, [1]);
    assert_eq!(
        world
            .ids("/api/kills/characterID/90000012/shipTypeID/29990/")
            .await,
        [1]
    );
    // Somebody flew that, but not this one.
    assert_eq!(
        world
            .ids("/api/kills/characterID/90000012/shipTypeID/621/")
            .await,
        [0i64; 0]
    );
    assert_eq!(
        world
            .ids("/api/kills/corporationID/98000011/shipTypeID/621/")
            .await,
        [1]
    );
    assert_eq!(world.ids("/api/kills/shipTypeID/621/").await, [3, 2, 1]);
    assert_eq!(
        world
            .ids("/api/kills/shipTypeID/621/solarSystemID/30000142/")
            .await,
        [3]
    );
    assert_eq!(world.ids("/api/losses/characterID/90000012/").await, [3]);
    assert_eq!(world.ids("/api/losses/solarSystemID/30000142/").await, [3]);
    assert_eq!(world.ids("/api/solo/characterID/90000012/").await, [3]);
    assert_eq!(world.ids("/api/solo/characterID/90000050/").await, [3, 2]);
    assert_eq!(world.ids("/api/solo/shipTypeID/22456/").await, [2]);
}

#[tokio::test]
async fn nothing_is_answered_before_the_archives_are_read() {
    let world = world().await;
    let path = "/api/losses/characterID/7/";
    assert_eq!(world.get(path).await.0, StatusCode::SERVICE_UNAVAILABLE);

    // One that cannot be read is left over, and the mirror not complete.
    world.put("/archives/totals.json", r#"{"20261228": 1}"#);
    world.put(LAST, "not an archive");
    assert_eq!(world.catch_up().await, 0);
    assert_eq!(world.get(path).await.0, StatusCode::SERVICE_UNAVAILABLE);

    world.put(LAST, day(&[killmail(1, 7, 29990)]));
    world.catch_up().await;
    assert_eq!(world.ids(path).await, [1]);
}

#[tokio::test]
async fn a_day_is_only_read_again_when_eve_ref_has_more_of_it() {
    let world = world().await;
    // A day that is counted but not packed yet does not hold up the others.
    world.put("/archives/totals.json", r#"{"20261228": 1, "20261229": 9}"#);
    world.put(LAST, day(&[killmail(1, 7, 29990)]));
    assert_eq!(world.catch_up().await, 1);
    assert_eq!(world.catch_up().await, 0);

    world.put("/archives/totals.json", r#"{"20261228": 2, "20261229": 9}"#);
    world.put(LAST, day(&[killmail(1, 7, 29990), killmail(2, 7, 29990)]));
    assert_eq!(world.catch_up().await, 1);
    assert_eq!(world.ids("/api/losses/characterID/7/").await, [2, 1]);
}

#[tokio::test]
async fn the_feed_is_followed_and_gone_on_with_after_a_restart() {
    let world = world().await;
    let entry = |id| {
        json!({"killmail_id": id, "hash": "x", "esi": killmail(id, 7, 29990),
               "zkb": {"totalValue": 1.5e9, "solo": false}})
        .to_string()
    };
    // The archive had the first one, without its value.
    world.put("/archives/totals.json", r#"{"20261228": 1}"#);
    world.put(LAST, day(&[killmail(1, 7, 29990)]));
    world.catch_up().await;

    let pace = feed::Pace {
        next: Duration::from_millis(1),
        idle: Duration::from_millis(5),
        patience: 3,
    };
    let follow = || {
        let stop = CancellationToken::new();
        let run = feed::run(world.pool.clone(), world.source.clone(), pace, stop.clone());
        (tokio::spawn(run), stop)
    };
    let until = async |ids: &[i64]| {
        for _ in 0..400 {
            if world.ids("/api/losses/characterID/7/").await == ids {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{ids:?} never came");
    };

    world.put("/feed/sequence.json", r#"{"sequence": 100}"#);
    world.put("/feed/100.json", entry(1));
    world.put("/feed/101.json", "not a killmail");
    world.put("/feed/102.json", entry(2));
    let (task, stop) = follow();
    until(&[2, 1]).await;
    stop.cancel();
    task.await.unwrap();
    let (_, found) = world.get("/api/losses/characterID/7/").await;
    assert_eq!(found[1]["zkb"], json!({"totalValue": 1.5e9, "solo": false}));

    // 103 is gone for good: the feed is past it.
    world.put("/feed/sequence.json", r#"{"sequence": 104}"#);
    world.put("/feed/104.json", entry(4));
    let (task, stop) = follow();
    until(&[4, 2, 1]).await;
    stop.cancel();
    task.await.unwrap();
}
