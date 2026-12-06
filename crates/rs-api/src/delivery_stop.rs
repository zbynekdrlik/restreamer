//! Stopping a delivery instance (#446 third review).

use crate::delivery::DeliveryOrchestrator;

/// What a stop did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// This call tore the instance down (log capture, VPS delete, row `deleted`).
    Stopped,
    /// Another stop of the same instance is in flight in this process.
    AlreadyStopping,
    /// The event has no instance left to stop.
    NoInstance,
}

impl DeliveryOrchestrator {
    /// Wait for the background stops boot reconcile spawned (tests).
    #[cfg(test)]
    pub(crate) async fn join_background_stops(&self) {}
}

#[cfg(test)]
#[path = "delivery_stop_tests.rs"]
mod tests;
