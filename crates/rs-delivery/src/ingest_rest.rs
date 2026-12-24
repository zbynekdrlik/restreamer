//! #476: an ingest that died rests while its twin carries the program.
//!
//! YouTube takes an ingest session that is back within seconds for the same
//! stream: it joins the new session to the dead one and changes over to the
//! twin only at a later segment. Whatever the dead session did not send is
//! then a jump forward in the finished video, and the change-over a jump back
//! (camera-box release test 23.12.2026: 54 and 11 pictures); sending the
//! chunk again shows the part already sent twice. An ingest that stays away
//! long enough makes YouTube change over to the twin, which has every
//! picture, and coming back then disturbs nothing.

use std::time::Duration;

use tokio::time::Instant;

/// How long an ingest that died stays away while its twin carries the
/// program. Measured on finished YouTube videos with numbered pictures
/// (#476, 23.12.2026).
pub(crate) const INGEST_REST: Duration = Duration::from_secs(60);

/// The rest of one ingest.
#[derive(Debug, Default)]
pub(crate) struct IngestRest {
    until: Option<Instant>,
}

impl IngestRest {
    pub(crate) fn begin(&mut self, now: Instant) {
        self.until = Some(now + INGEST_REST);
        tracing::info!(
            rest_secs = INGEST_REST.as_secs(),
            "a YouTube ingest that was on air died: it stays away while its twin carries (#476)"
        );
    }

    /// Whether the ingest skips its next chunk. The rest ends for good when
    /// its time is over or the twin does not deliver any more: with both
    /// ingests away a jump beats darkness.
    pub(crate) fn holds(&mut self, now: Instant, twin_delivers: bool) -> bool {
        let holds = twin_delivers && self.until.is_some_and(|until| now < until);
        if !holds && self.until.take().is_some() {
            tracing::info!(
                twin_delivers,
                "the YouTube ingest that died comes back with this chunk (#476)"
            );
        }
        holds
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_rest_lasts_its_time_and_not_longer() {
        let start = Instant::now();
        let mut rest = IngestRest::default();
        assert!(!rest.holds(start, true), "nothing died");
        rest.begin(start);
        assert!(rest.holds(start, true));
        assert!(rest.holds(start + INGEST_REST - Duration::from_millis(1), true));
        assert!(!rest.holds(start + INGEST_REST, true));
        assert!(!rest.holds(start, true), "over is over");
    }

    #[tokio::test(start_paused = true)]
    async fn a_rest_ends_for_good_when_the_twin_stops_carrying() {
        let start = Instant::now();
        let mut rest = IngestRest::default();
        rest.begin(start);
        assert!(!rest.holds(start, false));
        assert!(!rest.holds(start, true), "the ingest is on its way back");
    }
}
