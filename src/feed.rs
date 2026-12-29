//! What is lost from now on, from zKillboard's R2Z2 feed: a numbered file for each killmail.
//! Every app on an address shares its limit of 15 requests a second, so in production this
//! reads the cache `KillFeed` and the others read (`R2Z2_BASE_URL`).

use std::time::Duration;

use reqwest::StatusCode;
use serde::Deserialize;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::archive::pause;
use crate::killmails::{self, EsiKillmail, Killmail, Zkb};
use crate::source::{RETRY, Source, retry_after, throttled};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// How the feed is paced, for the tests to do it faster.
#[derive(Debug, Clone, Copy)]
pub struct Pace {
    /// Between two killmails while there are more.
    pub next: Duration,
    /// When there is nothing new: zKillboard asks for six seconds.
    pub idle: Duration,
    /// How often a missing killmail is asked for before the feed is asked where it is.
    pub patience: u32,
}

impl Default for Pace {
    fn default() -> Self {
        Pace {
            next: Duration::from_millis(250),
            idle: Duration::from_secs(6),
            patience: 10,
        }
    }
}

#[derive(Deserialize)]
struct Head {
    sequence: i64,
}

#[derive(Deserialize)]
struct Entry {
    esi: EsiKillmail,
    #[serde(default)]
    zkb: Zkb,
}

async fn head(source: &Source) -> Result<i64, Error> {
    let url = format!("{}/sequence.json", source.feed);
    let answer = source.http.get(url).send().await?.error_for_status()?;
    Ok(answer.json::<Head>().await?.sequence)
}

enum Next {
    Read,
    /// Not there: not yet, or not any more.
    Missing,
    Throttled(Option<Duration>),
}

/// Read one killmail of the feed and keep it, with how far the feed has been read.
async fn take(pool: &PgPool, source: &Source, sequence: i64) -> Result<Next, Error> {
    let url = format!("{}/{sequence}.json", source.feed);
    let answer = source.http.get(url).send().await?;
    match answer.status() {
        StatusCode::NOT_FOUND => return Ok(Next::Missing),
        StatusCode::TOO_MANY_REQUESTS => return Ok(Next::Throttled(retry_after(&answer))),
        _ => {}
    }
    let bytes = answer.error_for_status()?.bytes().await?;
    match serde_json::from_slice::<Entry>(&bytes) {
        Ok(entry) => {
            if let Some(killmail) = Killmail::of(&entry.esi, entry.zkb) {
                killmails::store(pool, &[killmail]).await?;
            }
        }
        // It will not get better: go on, the archives will have it.
        Err(err) => tracing::warn!(sequence, error = %err, "killmail of the feed skipped"),
    }
    sqlx::query("update progress set feed_sequence = $1, feed_updated_at = now()")
        .bind(sequence)
        .execute(pool)
        .await?;
    Ok(Next::Read)
}

/// Where to go on: after the last one read, or where the feed is now.
async fn start(pool: &PgPool, source: &Source) -> Result<i64, Error> {
    let last: Option<i64> = sqlx::query_scalar("select feed_sequence from progress")
        .fetch_one(pool)
        .await?;
    match last {
        Some(last) => Ok(last + 1),
        None => head(source).await,
    }
}

pub async fn run(pool: PgPool, source: Source, pace: Pace, stop: CancellationToken) {
    let mut sequence = loop {
        match start(&pool, &source).await {
            Ok(sequence) => break sequence,
            Err(err) => tracing::warn!(error = %err, "the feed does not say where it is"),
        }
        if pause(&stop, RETRY).await {
            return;
        }
    };
    tracing::info!(sequence, "following the feed");
    let (mut missing, mut refused) = (0, 0);
    loop {
        let next = take(&pool, &source, sequence).await;
        if !matches!(next, Ok(Next::Throttled(_))) {
            refused = 0;
        }
        let wait = match next {
            Ok(Next::Read) => {
                missing = 0;
                sequence += 1;
                pace.next
            }
            Ok(Next::Missing) => {
                missing += 1;
                // Not only late when the feed is past it. What is jumped over comes with
                // the archives.
                if missing >= pace.patience {
                    missing = 0;
                    match head(&source).await {
                        Ok(now) if now > sequence => {
                            tracing::warn!(from = sequence, to = now, "the feed went on without");
                            sequence = now;
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::warn!(error = %err, "the feed does not say where it is");
                        }
                    }
                }
                pace.idle
            }
            Ok(Next::Throttled(asked)) => {
                refused += 1;
                let wait = throttled(refused, asked);
                tracing::warn!(
                    sequence,
                    wait = wait.as_secs(),
                    "the feed asks to slow down"
                );
                wait
            }
            Err(err) => {
                tracing::warn!(sequence, error = %err, "the feed failed");
                RETRY
            }
        };
        if pause(&stop, wait).await {
            return;
        }
    }
}
