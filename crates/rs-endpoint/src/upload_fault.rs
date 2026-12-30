//! Upload faults the CI tests make on purpose (`/api/v1/_test/s3-*`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// How long a held upload hangs: as long as the S3 library waits for a storage
/// that does not answer (31.12.2026, chunk 141, #459).
pub(crate) const HOLD: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
pub struct UploadFault {
    blocked: AtomicBool,
    hold_next: AtomicBool,
}

impl UploadFault {
    /// Pause every upload (an outage of the line), or go on.
    pub fn block(&self, blocked: bool) {
        self.blocked.store(blocked, Ordering::Relaxed);
    }

    pub fn is_blocked(&self) -> bool {
        self.blocked.load(Ordering::Relaxed)
    }

    /// Let the next chunk's upload hang while the ones after it go on.
    pub fn hold_next(&self) {
        self.hold_next.store(true, Ordering::Relaxed);
    }

    /// Whether this chunk is the one to hold. Exactly one is.
    pub(crate) fn take_hold(&self) -> bool {
        self.hold_next.swap(false, Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uploads_are_blocked_until_they_are_not() {
        let fault = UploadFault::default();
        assert!(!fault.is_blocked());
        fault.block(true);
        assert!(fault.is_blocked());
        fault.block(false);
        assert!(!fault.is_blocked());
    }

    #[test]
    fn exactly_one_chunk_is_held() {
        let fault = UploadFault::default();
        assert!(!fault.take_hold());
        fault.hold_next();
        assert!(fault.take_hold());
        assert!(!fault.take_hold());
    }
}
