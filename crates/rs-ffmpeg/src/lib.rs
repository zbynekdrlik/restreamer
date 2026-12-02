/// FFmpeg process management for streaming endpoints.
///
/// Spawns and manages ffmpeg processes for different streaming service types.
/// Each service type (Facebook, YouTube RTMP, etc.) has a specific ffmpeg
/// command configuration.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

async fn drain_stderr<R: tokio::io::AsyncBufRead + Unpin>(
    reader: R,
    stderr_lines: Arc<Mutex<VecDeque<String>>>,
    alias_for_log: &str,
) {
    let mut lines = reader.lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Ok(mut buf) = stderr_lines.lock() {
            if buf.len() >= STDERR_BUFFER_SIZE {
                buf.pop_front();
            }
            buf.push_back(line);
        }
    }
    tracing::debug!(alias = %alias_for_log, "ffmpeg stderr drain task finished");
}

#[derive(Debug, Error)]
pub enum FfmpegError {
    #[error("ffmpeg spawn failed: {0}")]
    SpawnFailed(#[from] std::io::Error),
    #[error("ffmpeg stdin closed")]
    StdinClosed,
    #[error("ffmpeg process exited with code {0}")]
    ProcessExited(i32),
    #[error("ffmpeg not found")]
    NotFound,
}

/// Supported streaming service types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ServiceType {
    #[serde(rename = "FB")]
    Facebook,
    #[serde(rename = "YT_RTMP")]
    YtRtmp,
    #[serde(rename = "VIMEO")]
    Vimeo,
    #[serde(rename = "INSTAGRAM")]
    Instagram,
    #[serde(rename = "TEST_FILE")]
    TestFile,
    /// #444: any `rtmp://` / `rtmps://` server (e.g. Castr). The URL is the
    /// endpoint's own, so wherever a URL is built for this type the
    /// "stream key" argument carries the FULL push URL
    /// (`rs_core::custom_rtmp::push_url`), resolved once by the delivery
    /// VPS before the endpoint starts.
    #[serde(rename = "CUSTOM_RTMP")]
    CustomRtmp,
}

impl std::fmt::Display for ServiceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Facebook => write!(f, "FB"),
            Self::YtRtmp => write!(f, "YT_RTMP"),
            Self::Vimeo => write!(f, "VIMEO"),
            Self::Instagram => write!(f, "INSTAGRAM"),
            Self::TestFile => write!(f, "TEST_FILE"),
            Self::CustomRtmp => write!(f, "CUSTOM_RTMP"),
        }
    }
}

impl std::str::FromStr for ServiceType {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "FB" => Ok(Self::Facebook),
            "YT_RTMP" => Ok(Self::YtRtmp),
            "VIMEO" => Ok(Self::Vimeo),
            "INSTAGRAM" => Ok(Self::Instagram),
            "TEST_FILE" => Ok(Self::TestFile),
            "CUSTOM_RTMP" => Ok(Self::CustomRtmp),
            other => Err(format!("unknown service type: {other}")),
        }
    }
}

/// Build the ffmpeg command arguments for a given service type and stream key.
/// All endpoints use FLV input from pipe.
pub fn build_ffmpeg_args(service_type: ServiceType, stream_key: &str, alias: &str) -> Vec<String> {
    match service_type {
        ServiceType::YtRtmp => {
            build_flv_rtmp_args(&format!("rtmp://a.rtmp.youtube.com/live2/{stream_key}"))
        }
        ServiceType::Facebook => build_flv_rtmp_args(&format!(
            "rtmps://live-api-s.facebook.com:443/rtmp/{stream_key}"
        )),
        ServiceType::Vimeo => build_flv_rtmp_args(&format!(
            "rtmps://rtmp-global.cloud.vimeo.com:443/live/{stream_key}"
        )),
        ServiceType::Instagram => build_flv_rtmp_args(&format!(
            "rtmps://live-upload.instagram.com:443/rtmp/{stream_key}"
        )),
        ServiceType::TestFile => build_test_file_args(alias),
        // The key slot carries the full push URL (see `ServiceType::CustomRtmp`).
        ServiceType::CustomRtmp => build_flv_rtmp_args(stream_key),
    }
}

/// FLV->FLV passthrough for RTMP/RTMPS endpoints.
/// Minimal flags: input is already valid FLV, just forward bytes.
/// No genpts, no avoid_negative_ts, no copytb, no bsf needed.
fn build_flv_rtmp_args(url: &str) -> Vec<String> {
    vec![
        "-re".into(),
        "-f".into(),
        "flv".into(),
        "-loglevel".into(),
        "info".into(),
        "-i".into(),
        "pipe:".into(),
        "-c".into(),
        "copy".into(),
        "-f".into(),
        "flv".into(),
        "-flvflags".into(),
        "no_duration_filesize".into(),
        url.to_string(),
    ]
}

fn build_test_file_args(alias: &str) -> Vec<String> {
    let output_dir = std::env::var("RESTREAMER_TEST_OUTPUT_DIR")
        .unwrap_or_else(|_| std::env::temp_dir().to_string_lossy().to_string());
    let safe_alias = alias.replace([' ', '/'], "_");
    let output_path = PathBuf::from(&output_dir)
        .join(format!("restreamer_test_{safe_alias}.flv"))
        .to_string_lossy()
        .to_string();
    vec![
        "-re".into(),
        "-f".into(),
        "flv".into(),
        "-loglevel".into(),
        "info".into(),
        "-i".into(),
        "pipe:".into(),
        "-f".into(),
        "flv".into(),
        "-c".into(),
        "copy".into(),
        output_path,
    ]
}

/// Max stderr lines to keep in the ring buffer.
const STDERR_BUFFER_SIZE: usize = 30;

/// Managed ffmpeg process with stdin pipe for writing data.
pub struct FfmpegProcess {
    child: Child,
    service_type: ServiceType,
    alias: String,
    stderr_lines: Arc<Mutex<VecDeque<String>>>,
}

impl FfmpegProcess {
    /// Spawn a new ffmpeg process for the given service type.
    pub fn spawn(
        service_type: ServiceType,
        stream_key: &str,
        alias: &str,
    ) -> Result<Self, FfmpegError> {
        let args = build_ffmpeg_args(service_type, stream_key, alias);
        tracing::info!(
            service_type = %service_type,
            alias = alias,
            "Spawning ffmpeg"
        );

        let mut child = Command::new("ffmpeg")
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;

        // Spawn a background task to drain stderr and capture last N lines.
        let stderr = child.stderr.take();
        let stderr_lines: Arc<Mutex<VecDeque<String>>> =
            Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_BUFFER_SIZE)));
        let stderr_lines_clone = Arc::clone(&stderr_lines);
        let alias_owned = alias.to_string();
        tokio::spawn(async move {
            drain_stderr(
                BufReader::new(stderr.expect("stderr is piped")),
                stderr_lines_clone,
                &alias_owned,
            )
            .await;
        });

        Ok(Self {
            child,
            service_type,
            alias: alias.to_string(),
            stderr_lines,
        })
    }

    /// Write data to ffmpeg's stdin.
    pub async fn write(&mut self, data: &[u8]) -> Result<(), FfmpegError> {
        let stdin = self.child.stdin.as_mut().ok_or(FfmpegError::StdinClosed)?;
        stdin
            .write_all(data)
            .await
            .map_err(|_| FfmpegError::StdinClosed)?;
        stdin.flush().await.map_err(|_| FfmpegError::StdinClosed)?;
        Ok(())
    }

    /// Check if the process is still running.
    pub fn is_alive(&mut self) -> bool {
        self.child.try_wait().ok().flatten().is_none()
    }

    /// Get the exit code if the process has exited.
    pub fn try_exit_code(&mut self) -> Option<i32> {
        self.child
            .try_wait()
            .ok()
            .flatten()
            .map(|s| s.code().unwrap_or(-1))
    }

    /// Kill the process.
    pub async fn kill(&mut self) {
        let _ = self.child.kill().await;
    }

    /// Get the last stderr line captured from ffmpeg.
    pub fn last_stderr_line(&self) -> Option<String> {
        self.stderr_lines
            .lock()
            .ok()
            .and_then(|buf| buf.back().cloned())
    }

    /// Get all captured stderr lines (up to STDERR_BUFFER_SIZE).
    pub fn stderr_lines(&self) -> Vec<String> {
        self.stderr_lines
            .lock()
            .ok()
            .map(|buf| buf.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Get the captured stderr tail joined by newlines (up to
    /// STDERR_BUFFER_SIZE lines). Returns None when empty so callers can
    /// treat absence and emptiness identically.
    pub fn stderr_tail(&self) -> Option<String> {
        join_stderr_tail(self.stderr_lines())
    }

    pub fn service_type(&self) -> ServiceType {
        self.service_type
    }

    pub fn alias(&self) -> &str {
        &self.alias
    }
}

/// Pure helper extracted so the multi-line join logic can be unit-tested
/// without spawning ffmpeg.
pub(crate) fn join_stderr_tail(lines: Vec<String>) -> Option<String> {
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_stderr_tail_empty_returns_none() {
        assert_eq!(join_stderr_tail(vec![]), None);
    }

    #[test]
    fn join_stderr_tail_single_line_returns_that_line_verbatim() {
        let lines = vec!["only line".to_string()];
        assert_eq!(join_stderr_tail(lines), Some("only line".to_string()));
    }

    #[test]
    fn join_stderr_tail_multiple_lines_joined_with_newline_in_order() {
        let lines = vec![
            "first".to_string(),
            "second".to_string(),
            "third".to_string(),
        ];
        assert_eq!(
            join_stderr_tail(lines),
            Some("first\nsecond\nthird".to_string())
        );
    }

    #[test]
    fn join_stderr_tail_preserves_empty_inner_lines() {
        let lines = vec!["alpha".to_string(), String::new(), "gamma".to_string()];
        assert_eq!(join_stderr_tail(lines), Some("alpha\n\ngamma".to_string()));
    }

    #[test]
    fn service_type_display_roundtrip() {
        let types = [
            ServiceType::Facebook,
            ServiceType::YtRtmp,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::TestFile,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let s = st.to_string();
            let parsed: ServiceType = s.parse().unwrap();
            assert_eq!(parsed, st);
        }
    }

    #[test]
    fn service_type_serde_roundtrip() {
        let types = [
            ServiceType::Facebook,
            ServiceType::YtRtmp,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::TestFile,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let json = serde_json::to_string(&st).unwrap();
            let parsed: ServiceType = serde_json::from_str(&json).unwrap();
            assert_eq!(parsed, st);
        }
    }

    #[test]
    fn build_facebook_args_correct() {
        let args = build_ffmpeg_args(ServiceType::Facebook, "fb-key", "Facebook");
        assert!(args.iter().any(|a| a.contains("live-api-s.facebook.com")));
        assert!(args.iter().any(|a| a.contains("fb-key")));
        assert!(args.contains(&"flv".to_string()));
        assert!(args.contains(&"copy".to_string()));
    }

    #[test]
    fn build_yt_rtmp_args_correct() {
        let args = build_ffmpeg_args(ServiceType::YtRtmp, "yt-key", "YT RTMP");
        assert!(args.iter().any(|a| a.contains("a.rtmp.youtube.com")));
        assert!(args.iter().any(|a| a.contains("yt-key")));
        assert!(args.contains(&"flv".to_string()));
        // Full passthrough (no audio re-encode)
        assert!(args.contains(&"-c".to_string()));
        assert!(args.contains(&"copy".to_string()));
        assert!(
            !args.contains(&"-c:a".to_string()),
            "should not have separate audio codec"
        );
        assert!(
            !args.contains(&"aac".to_string()),
            "should not re-encode audio"
        );
        // FLV path should NOT have genpts, copytb, bsf, avoid_negative_ts
        assert!(
            !args.contains(&"+genpts".to_string()),
            "FLV path should not have genpts"
        );
        assert!(
            !args.contains(&"-copytb".to_string()),
            "FLV path should not have copytb"
        );
        assert!(
            !args.contains(&"-bsf:a".to_string()),
            "FLV path should not have bsf"
        );
    }

    #[test]
    fn build_vimeo_args_correct() {
        let args = build_ffmpeg_args(ServiceType::Vimeo, "vimeo-key", "Vimeo");
        assert!(
            args.iter()
                .any(|a| a.contains("rtmp-global.cloud.vimeo.com"))
        );
        assert!(args.contains(&"flv".to_string()));
    }

    #[test]
    fn build_instagram_args_correct() {
        let args = build_ffmpeg_args(ServiceType::Instagram, "ig-key", "IG");
        assert!(args.iter().any(|a| a.contains("live-upload.instagram.com")));
        assert!(args.contains(&"flv".to_string()));
    }

    #[test]
    fn build_test_file_args_correct() {
        let args = build_ffmpeg_args(ServiceType::TestFile, "", "Test Stream");
        assert!(
            args.iter()
                .any(|a| a.contains("restreamer_test_Test_Stream.flv"))
        );
        assert!(args.contains(&"flv".to_string()));
        assert!(args.contains(&"copy".to_string()));
    }

    #[test]
    fn build_test_file_sanitizes_alias() {
        let args = build_ffmpeg_args(ServiceType::TestFile, "", "My/Bad Stream");
        assert!(args.iter().any(|a| a.contains("My_Bad_Stream")));
    }

    /// #444: the key slot of a custom RTMP endpoint is its full push URL,
    /// pushed verbatim as ffmpeg's output.
    #[test]
    fn build_custom_rtmp_args_push_the_given_url() {
        let args = build_ffmpeg_args(
            ServiceType::CustomRtmp,
            "rtmp://fr.castr.io/static/live_abc",
            "Castr",
        );
        assert_eq!(
            args.last().map(String::as_str),
            Some("rtmp://fr.castr.io/static/live_abc")
        );
        assert_eq!(
            "CUSTOM_RTMP".parse::<ServiceType>(),
            Ok(ServiceType::CustomRtmp)
        );
        assert_eq!(
            serde_json::to_string(&ServiceType::CustomRtmp).unwrap(),
            "\"CUSTOM_RTMP\""
        );
    }

    #[test]
    fn all_commands_have_pipe_input() {
        let types = [
            ServiceType::Facebook,
            ServiceType::YtRtmp,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::TestFile,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let args = build_ffmpeg_args(st, "key", "alias");
            assert!(
                args.contains(&"pipe:".to_string()),
                "{st} missing pipe: input"
            );
        }
    }

    #[test]
    fn all_commands_have_flv_input() {
        let types = [
            ServiceType::Facebook,
            ServiceType::YtRtmp,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::TestFile,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let args = build_ffmpeg_args(st, "key", "alias");
            let f_idx = args.iter().position(|a| a == "-f").unwrap();
            assert_eq!(args[f_idx + 1], "flv", "{st} missing flv input format");
        }
    }

    /// All FLV paths use `-re` for real-time pacing. The producer-side
    /// `rescale_flv_timestamps` in rs-inpoint ensures FLV tag timestamps
    /// match wall-clock span before the chunk is written, so `-re` drains
    /// at the correct rate. See #135.
    #[test]
    fn flv_paths_use_re_flag() {
        let types = [
            ServiceType::Facebook,
            ServiceType::YtRtmp,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::TestFile,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let args = build_ffmpeg_args(st, "key", "alias");
            assert!(
                args.contains(&"-re".to_string()),
                "{st} must have -re for real-time pacing"
            );
            assert!(
                !args.contains(&"-readrate".to_string()),
                "{st} must NOT have -readrate (use -re instead)"
            );
        }
    }

    #[test]
    fn flv_rtmp_commands_have_no_ts_artifacts() {
        let types = [
            ServiceType::YtRtmp,
            ServiceType::Facebook,
            ServiceType::Vimeo,
            ServiceType::Instagram,
            ServiceType::CustomRtmp,
        ];
        for st in types {
            let args = build_ffmpeg_args(st, "key", "alias");
            // FLV path should NOT have genpts, copytb, bsf, avoid_negative_ts
            assert!(
                !args.contains(&"+genpts".to_string()),
                "{st} should not have genpts"
            );
            assert!(
                !args.contains(&"-copytb".to_string()),
                "{st} should not have copytb"
            );
            assert!(
                !args.contains(&"-bsf:a".to_string()),
                "{st} should not have bsf"
            );
        }
    }
}
