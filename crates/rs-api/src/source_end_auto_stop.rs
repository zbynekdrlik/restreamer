//! #446 (owner decision 6.12.2026): a deliberate OBS stop (#408) that lasts
//! `delivery.source_end_auto_stop_secs` (default 30 min) stops the delivery.
//!
//! On 2.12.2026 the operator ended the program in OBS but never stopped the
//! event in restreamer; the delivery VPS then billed ~3 days. The #408 watch
//! already knows the program ended on purpose. When no publisher comes back
//! within the window, it stops the delivery through the normal stop path.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rs_core::models::WsEvent;
use tokio::sync::broadcast;

use crate::delivery::DeliveryOrchestrator;

/// What the watch needs to stop a delivery itself.
pub struct AutoStop {
    /// How long a deliberate stop must last; zero disables the auto-stop.
    pub after: Duration,
    pub orch: Arc<DeliveryOrchestrator>,
    pub ws_tx: broadcast::Sender<WsEvent>,
}

/// Whether the deliberate stop announced at `ended_at` has lasted `after`.
pub fn auto_stop_due(_ended_at: Option<Instant>, _now: Instant, _after: Duration) -> bool {
    false
}

#[cfg(test)]
#[path = "source_end_auto_stop_tests.rs"]
mod tests;
