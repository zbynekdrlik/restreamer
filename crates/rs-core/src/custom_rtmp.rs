//! Custom RTMP endpoint (#444): push to any `rtmp://` / `rtmps://` server.
//!
//! The fixed service types (YT_RTMP, FB, ...) hardcode their ingest URL and
//! only the stream key is free. A `CUSTOM_RTMP` endpoint stores the server
//! URL the operator copied from the destination (e.g. Castr's
//! `rtmp://fr.castr.io/static`) next to its stream key, and the pusher dials
//! `<server url>/<stream key>`.
//!
//! The host API validates the URL ([`validate_server_url`]) before it is
//! stored, and the delivery VPS validates it again before it starts the
//! endpoint, so a malformed URL is refused loudly in both places instead of
//! failing inside the pusher on every reconnect.

/// The `service_type` string of a custom RTMP endpoint.
pub const CUSTOM_RTMP_SERVICE_TYPE: &str = "CUSTOM_RTMP";

/// Longest server URL the API accepts.
pub const MAX_SERVER_URL_LEN: usize = 2048;

/// Validate a custom RTMP server URL and return it normalized (trimmed, no
/// trailing `/`).
///
/// Accepted: `rtmp://` or `rtmps://`, a non-empty host, an optional numeric
/// port (1-65535), and at least one path segment (the RTMP application, e.g.
/// `static` or `live`). Rejected: any other scheme, an empty host, user
/// credentials in the authority (`user:pass@host`: they would be stored and
/// served readable), whitespace or control characters, and a URL longer than
/// [`MAX_SERVER_URL_LEN`]. The error names the rule that failed, never the
/// URL itself.
pub fn validate_server_url(raw: &str) -> Result<String, &'static str> {
    let url = raw.trim().trim_end_matches('/');
    if url.is_empty() {
        return Err("the server URL is empty");
    }
    if url.len() > MAX_SERVER_URL_LEN {
        return Err("the server URL is too long");
    }
    if url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("the server URL contains whitespace or control characters");
    }
    let rest = url
        .strip_prefix("rtmps://")
        .or_else(|| url.strip_prefix("rtmp://"))
        .ok_or("the server URL must start with rtmp:// or rtmps://")?;
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None => (rest, ""),
    };
    if authority.contains('@') {
        return Err("the server URL must not carry user credentials");
    }
    let host = match authority.rsplit_once(':') {
        Some((host, port)) => {
            match port.parse::<u16>() {
                Ok(p) if p > 0 => {}
                _ => return Err("the server URL has an invalid port"),
            }
            host
        }
        None => authority,
    };
    if host.is_empty() {
        return Err("the server URL has no host");
    }
    if path.split('/').next().is_none_or(str::is_empty) {
        return Err("the server URL has no application path (e.g. /live)");
    }
    Ok(url.to_string())
}

/// The URL a custom RTMP endpoint pushes to: `<server url>/<stream key>`,
/// with exactly one `/` between them. An empty key pushes to the server URL
/// as given (for a destination whose URL already carries the stream name).
pub fn push_url(server_url: &str, stream_key: &str) -> String {
    let base = server_url.trim().trim_end_matches('/');
    let key = stream_key.trim().trim_start_matches('/');
    if key.is_empty() {
        base.to_string()
    } else {
        format!("{base}/{key}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn castr_url_is_accepted_unchanged() {
        assert_eq!(
            validate_server_url("rtmp://fr.castr.io/static"),
            Ok("rtmp://fr.castr.io/static".to_string())
        );
    }

    #[test]
    fn rtmps_with_port_and_nested_path_is_accepted() {
        assert_eq!(
            validate_server_url("rtmps://ingest.example.com:443/app/sub"),
            Ok("rtmps://ingest.example.com:443/app/sub".to_string())
        );
    }

    #[test]
    fn whitespace_and_trailing_slashes_are_trimmed() {
        assert_eq!(
            validate_server_url("  rtmp://fr.castr.io/static//  "),
            Ok("rtmp://fr.castr.io/static".to_string())
        );
    }

    #[test]
    fn other_schemes_are_rejected() {
        for url in [
            "http://fr.castr.io/static",
            "https://fr.castr.io/static",
            "srt://fr.castr.io/static",
            "RTMP://fr.castr.io/static",
            "fr.castr.io/static",
        ] {
            assert!(validate_server_url(url).is_err(), "{url} must be rejected");
        }
    }

    #[test]
    fn a_missing_host_is_rejected() {
        assert_eq!(
            validate_server_url("rtmp:///static"),
            Err("the server URL has no host")
        );
        assert_eq!(
            validate_server_url("rtmp://:1935/static"),
            Err("the server URL has no host")
        );
    }

    #[test]
    fn a_missing_application_path_is_rejected() {
        for url in ["rtmp://fr.castr.io", "rtmp://fr.castr.io/", "rtmp://h//x"] {
            assert_eq!(
                validate_server_url(url),
                Err("the server URL has no application path (e.g. /live)"),
                "{url}"
            );
        }
    }

    #[test]
    fn invalid_ports_are_rejected() {
        for url in [
            "rtmp://h:0/live",
            "rtmp://h:65536/live",
            "rtmp://h:abc/live",
            "rtmp://h:/live",
        ] {
            assert_eq!(
                validate_server_url(url),
                Err("the server URL has an invalid port"),
                "{url}"
            );
        }
        assert!(validate_server_url("rtmp://h:65535/live").is_ok());
        assert!(validate_server_url("rtmp://h:1/live").is_ok());
    }

    #[test]
    fn credentials_whitespace_and_empty_are_rejected() {
        assert_eq!(
            validate_server_url("rtmp://user:pw@h/live"),
            Err("the server URL must not carry user credentials")
        );
        for url in ["rtmp://h/li ve", "rtmp://h/li\u{7}ve"] {
            assert_eq!(
                validate_server_url(url),
                Err("the server URL contains whitespace or control characters"),
                "{url:?}"
            );
        }
        assert_eq!(validate_server_url("   "), Err("the server URL is empty"));
    }

    #[test]
    fn an_overlong_url_is_rejected() {
        let ok = format!("rtmp://h/{}", "a".repeat(MAX_SERVER_URL_LEN - 9));
        assert_eq!(ok.len(), MAX_SERVER_URL_LEN);
        assert!(validate_server_url(&ok).is_ok());
        let long = format!("{ok}a");
        assert_eq!(
            validate_server_url(&long),
            Err("the server URL is too long")
        );
    }

    #[test]
    fn push_url_joins_with_exactly_one_slash() {
        assert_eq!(
            push_url("rtmp://fr.castr.io/static", "live_abc"),
            "rtmp://fr.castr.io/static/live_abc"
        );
        assert_eq!(
            push_url("rtmp://fr.castr.io/static/", "/live_abc"),
            "rtmp://fr.castr.io/static/live_abc"
        );
    }

    #[test]
    fn push_url_with_an_empty_key_is_the_server_url() {
        assert_eq!(
            push_url("rtmp://h/live/stream/", "  "),
            "rtmp://h/live/stream"
        );
    }
}
