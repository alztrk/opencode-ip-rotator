//! OpenCode free-tier limit watchdog.
//!
//! Watches `metrics.rate_limited_requests`; whenever a new limit hit is
//! recorded it triggers an IP rotation so the next request leaves from a
//! fresh public IP.

use std::time::Duration;

use tokio::sync::watch;

use crate::context::SharedCtx;

pub async fn limit_watchdog(ctx: SharedCtx, mut shutdown: watch::Receiver<bool>) {
    let interval_secs = ctx.config.limit_watchdog_interval.max(1);
    let mut last_rate_limited = ctx.metrics.rate_limited_requests();
    tracing::info!(
        "OpenCode limit watchdog started (interval={interval_secs}s). IP rotates automatically on free-tier limit."
    );

    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(interval_secs)) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }

        let current = ctx.metrics.rate_limited_requests();
        if current <= last_rate_limited {
            continue;
        }
        last_rate_limited = current;

        tracing::warn!(
            "OpenCode free-tier usage limit detected (rate_limited_requests={current}). Rotating IP to reset limit..."
        );
        let rotated = ctx
            .rotator
            .rotate_warp("OpenCode free usage limit reached")
            .await;
        if !rotated {
            tracing::warn!("Automatic IP rotation on limit detection did not rotate the IP.");
        }
    }
    tracing::debug!("OpenCode limit watchdog stopped.");
}
