//! The part of zKillboard's API that lists killmails, with the same addresses and answers,
//! so a client only has to be pointed here: `/api/losses/characterID/1/shipTypeID/2/`, and
//! the same with `kills` and `solo`. What it cannot answer it refuses, for the client to ask
//! zKillboard: a 400 for a filter it does not have, a 503 while it is still filling up.

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use sqlx::PgPool;
use time::format_description::well_known::Rfc3339;
use tower_http::cors::CorsLayer;

use crate::items::unpack;
use crate::killmails::{self, Filter, Killmail, Only};

const LAST_PAGE: usize = 20;

pub fn router(pool: PgPool) -> Router {
    Router::new()
        .route("/api/{only}/{*filter}", get(list))
        .route("/api/status", get(status))
        .route("/up", get(up))
        .layer(CorsLayer::permissive())
        .with_state(pool)
}

/// What an address asks for: pairs of a name and an id. An error says what is wrong with it.
fn read(only: &str, path: &str) -> Result<Filter, String> {
    let only = match only {
        "losses" => Only::Losses,
        "kills" => Only::Kills,
        "solo" => Only::Solo,
        _ => return Err(format!("{only} is not mirrored")),
    };
    let mut filter = Filter {
        only,
        page: 1,
        ..Filter::default()
    };
    let mut parts = path.trim_matches('/').split('/');
    while let Some(name) = parts.next() {
        let id = parts.next().and_then(|id| id.parse::<i64>().ok());
        let id = id
            .filter(|id| *id > 0)
            .ok_or_else(|| format!("{name} needs an id"))?;
        match name {
            "characterID" => filter.character_id = Some(id),
            "corporationID" => filter.corporation_id = Some(id),
            "allianceID" => filter.alliance_id = Some(id),
            "shipTypeID" | "shipID" => filter.ship_type_id = Some(id),
            "solarSystemID" | "systemID" => filter.solar_system_id = Some(id),
            "page" => {
                let page = usize::try_from(id).ok().filter(|page| *page <= LAST_PAGE);
                filter.page = page.ok_or_else(|| format!("there are {LAST_PAGE} pages at most"))?;
            }
            _ => return Err(format!("{name} is not mirrored")),
        }
    }
    if !filter.is_narrow() {
        return Err("say whose, which ship or where".into());
    }
    Ok(filter)
}

fn error(status: StatusCode, why: &str) -> Response {
    (status, Json(json!({ "error": why }))).into_response()
}

async fn list(State(pool): State<PgPool>, Path((only, path)): Path<(String, String)>) -> Response {
    let filter = match read(&only, &path) {
        Ok(filter) => filter,
        Err(why) => return error(StatusCode::BAD_REQUEST, &why),
    };
    let found = match is_complete(&pool).await {
        Ok(true) => killmails::find(&pool, &filter).await,
        Ok(false) => return error(StatusCode::SERVICE_UNAVAILABLE, "still filling up"),
        Err(err) => Err(err),
    };
    match found {
        Ok(found) => {
            let found: Vec<Value> = found.iter().map(as_zkillboard).collect();
            ([(header::CACHE_CONTROL, "public, max-age=60")], Json(found)).into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, only, path, "killmails not read");
            error(StatusCode::INTERNAL_SERVER_ERROR, "try again later")
        }
    }
}

async fn is_complete(pool: &PgPool) -> sqlx::Result<bool> {
    sqlx::query_scalar("select complete_since is not null from progress")
        .fetch_one(pool)
        .await
}

fn as_zkillboard(one: &Killmail) -> Value {
    let mut victim = json!({
        "ship_type_id": one.ship_type_id,
        "items": unpack(&one.items),
    });
    // Left out and not null when there is none, as EVE does it.
    for (name, id) in [
        ("character_id", one.character_id),
        ("corporation_id", one.corporation_id),
        ("alliance_id", one.alliance_id),
    ] {
        if let Some(id) = id {
            victim[name] = id.into();
        }
    }
    let mut zkb = json!({ "solo": one.solo });
    if let Some(value) = one.value {
        zkb["totalValue"] = value.into();
    }
    json!({
        "killmail_id": one.id,
        "killmail_time": one.time.format(&Rfc3339).unwrap_or_default(),
        "solar_system_id": one.solar_system_id,
        "victim": victim,
        "zkb": zkb,
    })
}

/// How much is there, and how far the archives and the feed have been read.
async fn status(State(pool): State<PgPool>) -> Response {
    let row: sqlx::Result<Value> = sqlx::query_scalar::<_, String>(
        "select json_build_object(
            'killmails', (select coalesce(sum(kept), 0) from imported_days),
            'days', (select count(*) from imported_days),
            'from', (select min(day) from imported_days),
            'to', (select max(day) from imported_days),
            'newest', (select max(id) from killmails),
            'complete_since', complete_since,
            'feed_sequence', feed_sequence,
            'feed_updated_at', feed_updated_at
         )::text from progress",
    )
    .fetch_one(&pool)
    .await
    .map(|text| serde_json::from_str(&text).unwrap_or_default());
    match row {
        Ok(status) => Json(status).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "status not read");
            error(StatusCode::INTERNAL_SERVER_ERROR, "try again later")
        }
    }
}

async fn up(State(pool): State<PgPool>) -> StatusCode {
    match sqlx::query("select 1").execute(&pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_is_read_in_any_order() {
        let anna = Filter {
            character_id: Some(1),
            ship_type_id: Some(2),
            page: 1,
            ..Filter::default()
        };
        assert_eq!(
            read("losses", "characterID/1/shipTypeID/2/"),
            Ok(anna.clone())
        );
        assert_eq!(read("losses", "shipID/2/characterID/1"), Ok(anna.clone()));
        let third = Filter {
            only: Only::Kills,
            page: 3,
            ..anna
        };
        assert_eq!(
            read("kills", "characterID/1/shipTypeID/2/page/3/"),
            Ok(third)
        );
    }

    #[test]
    fn what_is_not_mirrored_is_refused() {
        for path in [
            "",
            "characterID",
            "characterID/anna",
            "characterID/-1",
            "regionID/1",
            "locationID/1",
            "characterID/1/page/21",
        ] {
            assert!(read("losses", path).is_err(), "{path}");
        }
        assert!(read("awox", "characterID/1").is_err());
    }
}
