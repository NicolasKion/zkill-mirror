//! Where killmails come from, and how both places are asked: who is calling is always said,
//! and a 429 is waited out.

use std::time::Duration;

use reqwest::header::RETRY_AFTER;

/// How long is waited after a failure, and after the first of several 429s.
pub const RETRY: Duration = Duration::from_secs(30);
/// The longest wait after a 429: zKillboard's feed bans an address for an hour.
const LONGEST: Duration = Duration::from_hours(1);

#[derive(Debug, Clone)]
pub struct Source {
    pub http: reqwest::Client,
    /// EVE Ref's killmail archives.
    pub archives: String,
    /// zKillboard's live feed, or a cache of it.
    pub feed: String,
}

impl Source {
    pub fn new(archives: &str, feed: &str, user_agent: &str) -> reqwest::Result<Source> {
        let http = reqwest::Client::builder()
            .user_agent(user_agent)
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .build()?;
        Ok(Source {
            http,
            archives: archives.trim_end_matches('/').into(),
            feed: feed.trim_end_matches('/').into(),
        })
    }
}

/// How long the server asked to be left alone, in seconds.
pub fn retry_after(response: &reqwest::Response) -> Option<Duration> {
    let seconds = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    seconds.trim().parse().ok().map(Duration::from_secs)
}

/// The wait after the `nth` 429 in a row, from 1: twice as long each time, and never shorter
/// than was asked for.
pub fn throttled(nth: u32, asked: Option<Duration>) -> Duration {
    RETRY
        .saturating_mul(2u32.saturating_pow(nth.saturating_sub(1)))
        .max(asked.unwrap_or_default())
        .min(LONGEST)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_429_in_a_row_doubles_the_wait_up_to_an_hour() {
        let waits = [1, 2, 3, 8, u32::MAX].map(|nth| throttled(nth, None).as_secs());
        assert_eq!(waits, [30, 60, 120, 3600, 3600]);
        assert_eq!(throttled(1, Some(Duration::from_mins(5))).as_secs(), 300);
        assert_eq!(throttled(1, Some(Duration::from_hours(9))).as_secs(), 3600);
    }
}
