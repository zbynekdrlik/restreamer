//! What the pusher's two A/V guards report to its consumer.

use crate::av_invariant::AvInvariantEvent;

/// One edge of a guard, queued by the pusher and audited by the consumer.
/// Neither guard ever touches the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AvEvent {
    /// The wire relation of sound and picture broke or got back (#367).
    Invariant(AvInvariantEvent),
    /// The content's own skew stayed over `MAX_AV_SKEW_MS` (#369).
    SkewExceeded { skew_ms: i64 },
    /// That skew was measured back in bounds.
    SkewCleared { skew_ms: i64 },
}
