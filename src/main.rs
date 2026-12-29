use std::env::var;

use time::{Date, macros::format_description};
use tokio_util::sync::CancellationToken;
use zkill_mirror::{api, archive, connect, feed, source::Source};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// A setting, or what it is without one. Compose hands on an unset one as empty.
fn setting(name: &str, default: &str) -> String {
    var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default.into())
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(setting(
            "RUST_LOG", "info",
        )))
        .init();

    let database = setting(
        "DATABASE_URL",
        "postgres://mirror:mirror@127.0.0.1:5451/mirror",
    );
    let pool = connect(&database).await?;
    let source = Source::new(
        &setting("ARCHIVES_BASE_URL", "https://data.everef.net/killmails"),
        &setting("R2Z2_BASE_URL", "https://r2z2.zkillboard.com/ephemeral"),
        &setting(
            "HTTP_USER_AGENT",
            "zkill-mirror/0.1 (+https://killmail.space)",
        ),
    )?;
    let from = setting("ARCHIVES_FROM", "2007-01-01");
    let from = Date::parse(&from, format_description!("[year]-[month]-[day]"))?;

    let stop = CancellationToken::new();
    let mut running = Vec::new();
    if setting("ARCHIVES_ENABLED", "false") == "true" {
        let run = archive::run(pool.clone(), source.clone(), from, stop.clone());
        running.push(tokio::spawn(run));
    }
    if setting("FEED_ENABLED", "false") == "true" {
        let run = feed::run(pool.clone(), source, feed::Pace::default(), stop.clone());
        running.push(tokio::spawn(run));
    }

    let address = setting("BIND_ADDR", "127.0.0.1:3000");
    let listener = tokio::net::TcpListener::bind(&address).await?;
    tracing::info!("listening on http://{address}");
    axum::serve(listener, api::router(pool))
        .with_graceful_shutdown(async move {
            stopped().await;
            stop.cancel();
        })
        .await?;
    for task in running {
        task.await?;
    }
    Ok(())
}

/// Ctrl-C, or `docker stop`.
async fn stopped() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate()).expect("signals can be listened for");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}
