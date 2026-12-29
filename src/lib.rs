//! The fittings of everything lost in EVE Online, answered the way zKillboard's API does.

pub mod api;
pub mod archive;
pub mod feed;
pub mod items;
pub mod killmails;
pub mod source;

use std::str::FromStr as _;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

/// Connect, and bring the tables up to date.
pub async fn connect(url: &str) -> Result<PgPool, Box<dyn std::error::Error + Send + Sync>> {
    // Everything here can be read again from where it came, so a commit need not wait for
    // the disk.
    let options = PgConnectOptions::from_str(url)?.options([
        ("synchronous_commit", "off"),
        // A lookup is planned for who is asked about. The plan that is to suit everybody,
        // which Postgres turns to after a few times, reads far too much for most.
        ("plan_cache_mode", "force_custom_plan"),
    ]);
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(options)
        .await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
