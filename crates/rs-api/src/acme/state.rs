//! The certificate state `GET /api/v1/status` reports (#448): what is
//! served, the last renewal attempt and its result, why the feature is off.

use std::sync::{Mutex, PoisonError};

use rs_core::models::TlsStatus;

use super::cert::CertInfo;

/// Shared by the renewal task (writer) and the status handler (reader).
/// `None` inside = the feature is disabled (`api.acme.enabled` false).
#[derive(Debug, Default)]
pub struct TlsState {
    inner: Mutex<Option<TlsStatus>>,
}

impl TlsState {
    fn with<R>(&self, f: impl FnOnce(&mut TlsStatus) -> R) -> Option<R> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.as_mut().map(f)
    }

    /// The feature is on for `domain` on `port`.
    pub fn enable(&self, domain: &str, port: u16) {
        *self.inner.lock().unwrap_or_else(PoisonError::into_inner) = Some(TlsStatus {
            domain: domain.to_string(),
            port,
            ..TlsStatus::default()
        });
    }

    /// Why it is off or the listener is down (`None`: no problem).
    pub fn set_problem(&self, problem: Option<String>) {
        self.with(|s| s.problem = problem);
    }

    /// `info` is the served certificate now.
    pub fn served(&self, info: &CertInfo) {
        self.with(|s| {
            s.serving = true;
            s.cert_names = info.names.clone();
            s.not_after = Some(info.not_after);
        });
    }

    /// An attempt starts at `now`.
    pub fn attempt(&self, now: i64) {
        self.with(|s| s.last_attempt = Some(now));
    }

    /// The attempt got a certificate at `now`.
    pub fn attempt_ok(&self, now: i64) {
        self.with(|s| {
            s.last_result = Some("ok".to_string());
            s.last_success = Some(now);
            s.failures = 0;
        });
    }

    /// The attempt failed because of `why`: the failures in a row and
    /// whether the reason is the same as the last one's.
    pub fn attempt_failed(&self, why: &str) -> (u32, bool) {
        self.with(|s| {
            let result = format!("error: {why}");
            let repeated = s.last_result.as_deref() == Some(result.as_str());
            s.last_result = Some(result);
            s.failures = s.failures.saturating_add(1);
            (s.failures, repeated)
        })
        .unwrap_or((0, false))
    }

    /// The status at `now`, `None` while disabled.
    pub fn snapshot_at(&self, now: i64) -> Option<TlsStatus> {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.clone().map(|mut s| {
            s.days_left = s.not_after.map(|end| (end - now).div_euclid(86_400));
            s
        })
    }

    /// The status now, `None` while disabled.
    pub fn snapshot(&self) -> Option<TlsStatus> {
        self.snapshot_at(super::cert::now_secs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_reports_nothing_and_records_nothing() {
        let state = TlsState::default();
        state.attempt(5);
        assert_eq!(state.attempt_failed("x"), (0, false));
        assert_eq!(state.snapshot(), None);
    }

    #[test]
    fn the_state_follows_attempts_and_the_served_certificate() {
        let state = TlsState::default();
        state.enable("box.example.org", 443);
        state.set_problem(Some("no cert yet".into()));
        state.attempt(1_000);
        assert_eq!(state.attempt_failed("HTTP 500"), (1, false));
        assert_eq!(state.attempt_failed("HTTP 500"), (2, true));
        assert_eq!(state.attempt_failed("other"), (3, false));
        let s = state.snapshot_at(2_000).unwrap();
        assert_eq!(s.last_result.as_deref(), Some("error: other"));
        assert_eq!(
            (s.failures, s.last_attempt, s.serving),
            (3, Some(1_000), false)
        );
        state.served(&CertInfo {
            names: vec!["box.example.org".into()],
            not_after: 2_000 + 45 * 86_400,
        });
        state.attempt_ok(1_500);
        state.set_problem(None);
        let s = state.snapshot_at(2_000).unwrap();
        assert_eq!(s.domain, "box.example.org");
        assert_eq!(s.port, 443);
        assert!(s.serving);
        assert_eq!(s.problem, None);
        assert_eq!(s.cert_names, vec!["box.example.org".to_string()]);
        assert_eq!(s.days_left, Some(45));
        assert_eq!(s.last_result.as_deref(), Some("ok"));
        assert_eq!((s.last_success, s.failures), (Some(1_500), 0));
    }
}
