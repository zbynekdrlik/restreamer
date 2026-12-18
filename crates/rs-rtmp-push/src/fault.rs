//! #469: fault injection for the CI E2E ingest-death gate.
//!
//! On 17.12.2026 a YouTube primary ingest died mid-chunk (`Broken pipe`), and
//! the reconnect shifted it 1.4 s against the backup ingest (#467). No gate
//! ever killed an ingest, so a build with that bug passed every gate. A
//! [`FaultHook`] lets the delivery VPS end ONE live push session the way the
//! network did: the in-flight write fails, so the consumer's normal error,
//! re-send, mirror and reconnect paths run unchanged.
//!
//! - `Session::connect` registers a dup of its TCP socket on the pusher's
//!   hook. The dup comes from the safe std API (`try_clone_to_owned`): no
//!   `unsafe`, and no raw fd number that the kernel could hand to an unrelated
//!   socket after the session closed.
//! - The session holds the [`FaultRegistration`]. Its `Drop` clears the hook
//!   only while the hook still holds THIS session, so the dup closes with the
//!   session and a stale session never disarms a newer one.
//! - [`FaultHook::sever`] takes the dup and shuts the shared socket down in
//!   both directions: the next write fails with EPIPE, the read loop sees EOF
//!   and poisons the session. Both are `PushError::RemoteClosed`, the class
//!   of the real death.
//!
//! A pusher without a hook (every production endpoint) registers nothing.

use std::net::Shutdown;
use std::sync::{Arc, Mutex, MutexGuard};

/// The live session socket of one pusher, severable on request.
#[derive(Debug, Clone, Default)]
pub struct FaultHook {
    slot: Arc<Mutex<Slot>>,
}

#[derive(Debug, Default)]
struct Slot {
    /// The id the next registration gets.
    next_id: u64,
    /// The registered session: its id and the dup of its socket.
    live: Option<(u64, std::net::TcpStream)>,
}

/// Why [`FaultHook::sever`] severed nothing.
#[derive(Debug, thiserror::Error)]
pub enum SeverError {
    /// No live session is registered (not connected yet, closed, or already
    /// severed).
    #[error("no live push session to sever")]
    NoSession,
    /// The shutdown call itself failed.
    #[error("shutting the push socket down failed: {0}")]
    Io(#[from] std::io::Error),
}

/// A session's registration on a [`FaultHook`]; dropping it clears the hook
/// (only while the hook still holds this session).
#[derive(Debug)]
pub struct FaultRegistration {
    slot: Arc<Mutex<Slot>>,
    id: u64,
}

impl FaultHook {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        lock_slot(&self.slot)
    }

    /// Register `stream` as this hook's live session. The previous one, if
    /// any, is replaced (its later drop leaves the new one alone).
    pub fn register(&self, stream: &tokio::net::TcpStream) -> std::io::Result<FaultRegistration> {
        let dup = dup_socket(stream)?;
        let mut slot = self.lock();
        let id = slot.next_id;
        slot.next_id += 1;
        slot.live = Some((id, dup));
        Ok(FaultRegistration {
            slot: Arc::clone(&self.slot),
            id,
        })
    }

    /// A live session is registered: [`FaultHook::sever`] would hit it.
    pub fn is_armed(&self) -> bool {
        self.lock().live.is_some()
    }

    /// Shut the registered session's socket down in both directions, as a
    /// dead network would. The hook is disarmed: a second sever before the
    /// next connect is [`SeverError::NoSession`].
    pub fn sever(&self) -> Result<(), SeverError> {
        let (_, socket) = self.lock().live.take().ok_or(SeverError::NoSession)?;
        socket.shutdown(Shutdown::Both)?;
        Ok(())
    }

    /// Both handles are the same hook (clones of one another).
    pub fn same_hook(&self, other: &FaultHook) -> bool {
        Arc::ptr_eq(&self.slot, &other.slot)
    }
}

impl Drop for FaultRegistration {
    fn drop(&mut self) {
        let mut slot = lock_slot(&self.slot);
        if slot.live.as_ref().is_some_and(|(id, _)| *id == self.id) {
            slot.live = None;
        }
    }
}

/// A poisoned slot still holds a valid socket: a panic elsewhere must not
/// keep a dup open or stop a sever.
fn lock_slot(slot: &Mutex<Slot>) -> MutexGuard<'_, Slot> {
    slot.lock().unwrap_or_else(|e| e.into_inner())
}

/// A second handle to the same socket, owned (closed on drop).
fn dup_socket(stream: &tokio::net::TcpStream) -> std::io::Result<std::net::TcpStream> {
    #[cfg(unix)]
    let owned = std::os::fd::AsFd::as_fd(stream).try_clone_to_owned()?;
    #[cfg(windows)]
    let owned = std::os::windows::io::AsSocket::as_socket(stream).try_clone_to_owned()?;
    Ok(std::net::TcpStream::from(owned))
}

#[cfg(test)]
#[path = "fault_tests.rs"]
mod tests;
