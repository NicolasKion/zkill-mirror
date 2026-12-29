//! The history, from EVE Ref's daily archives. The newest day comes first, so the mirror is
//! of use long before it is complete. EVE Ref counts what it has for each day, and one whose
//! count has changed since is read again: that is also what fills a gap in the live feed.

use std::collections::HashMap;
use std::io::Read as _;
use std::time::Duration;

use sqlx::PgPool;
use time::{Date, macros::format_description};
use tokio_util::sync::CancellationToken;

use crate::killmails::{self, EsiKillmail, Killmail, Zkb};
use crate::source::{RETRY, Source, retry_after, throttled};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Between two days: they are read one at a time, and nobody waits for the last of them.
const PAUSE: Duration = Duration::from_millis(500);
/// How often the counts are looked at again.
const AGAIN: Duration = Duration::from_hours(6);

/// A day as the counts have it, with or without dashes.
fn day_of(key: &str) -> Option<Date> {
    let digits: String = key.chars().filter(char::is_ascii_digit).collect();
    Date::parse(&digits, format_description!("[year][month][day]")).ok()
}

/// What to keep of a `.tar.bz2` of killmails, a file for each. One that cannot be read is
/// left out.
fn read(bytes: &[u8]) -> std::io::Result<Vec<Killmail>> {
    // The archives are several streams one after the other, of which a plain decoder would
    // only read the first.
    let mut archive = tar::Archive::new(bzip2::read::MultiBzDecoder::new(bytes));
    let mut kept = Vec::new();
    let mut text = Vec::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        if entry.path()?.extension().is_none_or(|e| e != "json") {
            continue;
        }
        text.clear();
        entry.read_to_end(&mut text)?;
        match serde_json::from_slice::<EsiKillmail>(&text) {
            Ok(esi) => kept.extend(Killmail::of(&esi, Zkb::default())),
            Err(err) => tracing::debug!(error = %err, "killmail skipped"),
        }
    }
    Ok(kept)
}

/// The days to read, newest first, with how many killmails each has.
async fn pending(pool: &PgPool, source: &Source, from: Date) -> Result<Vec<(Date, i32)>, Error> {
    let url = format!("{}/totals.json", source.archives);
    let counts = source.http.get(url).send().await?.error_for_status()?;
    let counts: HashMap<String, i32> = counts.json().await?;
    let had: Vec<(Date, i32)> = sqlx::query_as("select day, killmails from imported_days")
        .fetch_all(pool)
        .await?;
    let had: HashMap<Date, i32> = had.into_iter().collect();
    let mut days: Vec<(Date, i32)> = counts
        .iter()
        .filter_map(|(day, count)| Some((day_of(day)?, *count)))
        .filter(|(day, count)| *day >= from && had.get(day) != Some(count))
        .collect();
    days.sort_unstable_by(|one, other| other.cmp(one));
    Ok(days)
}

enum Imported {
    Kept(usize),
    Nothing,
    Throttled(Option<Duration>),
}

async fn import(pool: &PgPool, source: &Source, day: Date, count: i32) -> Result<Imported, Error> {
    let url = format!("{}/{}/killmails-{day}.tar.bz2", source.archives, day.year());
    let answer = source.http.get(url).send().await?;
    match answer.status().as_u16() {
        404 => return Ok(Imported::Nothing),
        429 => return Ok(Imported::Throttled(retry_after(&answer))),
        _ => {}
    }
    let bytes = answer.error_for_status()?.bytes().await?;
    let kept = tokio::task::spawn_blocking(move || read(&bytes)).await??;
    killmails::store(pool, &kept).await?;
    sqlx::query(
        "insert into imported_days (day, killmails, kept) values ($1, $2, $3)
         on conflict (day) do update set killmails = excluded.killmails,
             kept = excluded.kept, imported_at = now()",
    )
    .bind(day)
    .bind(count)
    .bind(i32::try_from(kept.len())?)
    .execute(pool)
    .await?;
    Ok(Imported::Kept(kept.len()))
}

/// Read every day that is missing or has changed, once. Returns how many were read.
///
/// The first time none is left over, the mirror is complete and starts to answer.
pub async fn catch_up(
    pool: &PgPool,
    source: &Source,
    from: Date,
    stop: &CancellationToken,
) -> Result<usize, Error> {
    let days = pending(pool, source, from).await?;
    if !days.is_empty() {
        tracing::info!(days = days.len(), "archives to read");
    }
    let (mut read, mut refused, mut failed) = (0, 0, false);
    let mut days = days.into_iter().peekable();
    while let Some((day, count)) = days.peek().copied() {
        let wait = match import(pool, source, day, count).await {
            Ok(Imported::Throttled(asked)) => {
                refused += 1;
                let wait = throttled(refused, asked);
                tracing::warn!(%day, wait = wait.as_secs(), "EVE Ref asks to slow down");
                if pause(stop, wait).await {
                    return Ok(read);
                }
                continue;
            }
            Ok(Imported::Kept(kept)) => {
                tracing::info!(%day, kept, left = days.len() - 1, "archive read");
                read += 1;
                PAUSE
            }
            Ok(Imported::Nothing) => PAUSE,
            // The day stays missing, and is tried again with the next round.
            Err(err) => {
                tracing::warn!(%day, error = %err, "archive not read");
                failed = true;
                RETRY
            }
        };
        refused = 0;
        days.next();
        if days.peek().is_some() && pause(stop, wait).await {
            return Ok(read);
        }
    }
    if !failed {
        sqlx::query("update progress set complete_since = now() where complete_since is null")
            .execute(pool)
            .await?;
    }
    Ok(read)
}

pub async fn run(pool: PgPool, source: Source, from: Date, stop: CancellationToken) {
    loop {
        let wait = match catch_up(&pool, &source, from, &stop).await {
            Ok(_) => AGAIN,
            Err(err) => {
                tracing::warn!(error = %err, "EVE Ref's counts not read");
                RETRY
            }
        };
        if pause(&stop, wait).await {
            return;
        }
    }
}

/// Wait, or return `true` at once when it is time to stop.
pub async fn pause(stop: &CancellationToken, wait: Duration) -> bool {
    tokio::select! {
        () = stop.cancelled() => true,
        () = tokio::time::sleep(wait) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::date;

    #[test]
    fn a_day_is_read_with_or_without_dashes() {
        assert_eq!(day_of("20071205"), Some(date!(2007 - 12 - 05)));
        assert_eq!(day_of("2026-12-29"), Some(date!(2026 - 12 - 29)));
        assert_eq!(day_of("total"), None);
    }
}
