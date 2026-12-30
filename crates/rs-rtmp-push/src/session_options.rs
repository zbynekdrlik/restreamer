//! What the caller of `Session::connect` can choose (#489).

use std::time::Duration;

/// How a [`Session`](crate::Session) is opened. The defaults are what
/// YouTube and Facebook get; a sender inside one computer (streamer, #489)
/// wants to give up much sooner and try again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOptions {
    /// Bound of the name lookup, and again of the TCP connection.
    pub tcp_timeout: Duration,
    /// Bound of everything after the TCP connection until the server says
    /// `NetStream.Publish.Start`: TLS (rtmps), handshake, connect,
    /// createStream, publish.
    pub negotiate_timeout: Duration,
    /// Send our `@setDataFrame onMetaData` as the last step. Facebook shows
    /// nothing without one, but its values are fixed (1920x1080, 30/s,
    /// 44.1 kHz). A caller that sends a true one itself switches this off.
    pub announce_metadata: bool,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            tcp_timeout: Duration::from_secs(30),
            negotiate_timeout: Duration::from_secs(30),
            announce_metadata: true,
        }
    }
}
