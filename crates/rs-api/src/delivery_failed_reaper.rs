//! #446: tear down a delivery VPS whose instance is `failed` and has had no
//! successful health for [`FAILED_TEARDOWN_GRACE_SECS`].

use chrono::{DateTime, Utc};
use rs_core::models::WsEvent;
use tokio::sync::broadcast;

use crate::delivery::DeliveryOrchestrator;

/// How long a `failed` instance may go without a successful health before it
/// is torn down.
pub(crate) const FAILED_TEARDOWN_GRACE_SECS: u64 = 30 * 60;

/// Seconds the `failed` instance has gone without a successful health, when
/// that is past `grace_secs`; `None` when it must be left alone.
pub(crate) fn failed_teardown_due(
    _status: &str,
    _last_health_at: Option<&str>,
    _created_at: &str,
    _now: DateTime<Utc>,
    _grace_secs: u64,
) -> Option<u64> {
    None
}

impl DeliveryOrchestrator {
    /// One sweep over the `failed` delivery instances.
    pub async fn reap_failed_delivery_instances(
        &self,
        _ws_tx: Option<&broadcast::Sender<WsEvent>>,
    ) {
    }
}

#[cfg(test)]
#[path = "delivery_failed_reaper_tests.rs"]
mod tests;
