//! `scripts/install.ps1` writes the `config.json` a FRESH box boots with. Its
//! hardcoded S3 defaults are invisible to the Rust type system, so they rotted:
//! until 2026-07-27 the script defaulted to bucket `restreamer-chunks` with
//! region `eu-central-1` while the project had migrated to the fsn1 bucket
//! `restreamer-chunks-fsn1` (#278). Hetzner buckets are region-bound, so that
//! combination pointed at nothing — and once the old nbg1 bucket was deleted
//! (it had been billed unused since the migration) a fresh install could not
//! upload a single chunk.
//!
//! Two independent oracles, because either alone is escapable:
//!
//! 1. `Config::default()` — the values a binary boots with when `config.json`
//!    is absent. Pinning the script to a literal repeated in this file would
//!    re-create #348: the next migration would edit `config.rs`, and script +
//!    test would agree with each other while disagreeing with the code.
//! 2. The region-DERIVED shape of the other two values. Hetzner buckets are
//!    region-bound, so `<bucket>` must end `-<region>` and the endpoint host
//!    must be `<region>.your-objectstorage.com`. Without this, a copy-paste
//!    slip that mirrors the SAME wrong endpoint into both config.rs and the
//!    script (fsn1 bucket, hel1 endpoint) passes oracle 1 silently.

use rs_core::config::{Config, STANDARD_S3_REGION};

/// One physical line of the script, split into what the PowerShell parser would
/// see. `code` keeps string literals intact (the values live in them); `skeleton`
/// blanks their contents, so a brace, a `;` or a `bucket =` inside a string can
/// neither shift the block depth nor be mistaken for a separator or a key.
struct CodeLine {
    code: String,
    skeleton: String,
    /// The line's `;`-separated statements. A PowerShell hashtable may be
    /// written on one line (`s3 = @{ bucket = "x"; region = "y" }`), so key
    /// lookup works per statement, not per line.
    segments: Vec<CodeLine>,
}

impl CodeLine {
    fn leaf(code: String, skeleton: String) -> Self {
        Self {
            code,
            skeleton,
            segments: Vec::new(),
        }
    }

    /// The statements to search for a `key = value`: the `;`-separated parts if
    /// there are several, else the line itself.
    fn statements(&self) -> Vec<&CodeLine> {
        if self.segments.is_empty() {
            vec![self]
        } else {
            self.segments.iter().collect()
        }
    }
}

/// Strip PowerShell comments — `#` to end-of-line and `<# … #>` blocks — with
/// enough string awareness that a `#` inside a literal (a URL fragment, a
/// password) is NOT treated as a comment, and a `<#` inside a `#` comment does
/// NOT open a block. Output stays 1:1 with input lines, so line numbers hold.
fn code_lines(script: &str) -> Vec<CodeLine> {
    let mut out = Vec::new();
    let mut in_block = false;

    for line in script.lines() {
        let mut code = String::new();
        let mut skeleton = String::new();
        let bytes: Vec<char> = line.chars().collect();
        let mut i = 0;
        let mut quote: Option<char> = None;

        while i < bytes.len() {
            let c = bytes[i];

            if in_block {
                if c == '#' && bytes.get(i + 1) == Some(&'>') {
                    in_block = false;
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }

            if let Some(q) = quote {
                code.push(c);
                skeleton.push(if c == q { c } else { ' ' });
                if c == q {
                    quote = None;
                }
                i += 1;
                continue;
            }

            // Outside any string: comments start here and nowhere else.
            if c == '<' && bytes.get(i + 1) == Some(&'#') {
                in_block = true;
                i += 2;
                continue;
            }
            if c == '#' {
                break; // rest of the line is a comment
            }
            if c == '"' || c == '\'' {
                quote = Some(c);
            }
            code.push(c);
            skeleton.push(c);
            i += 1;
        }

        let segments = split_statements(&code, &skeleton);
        out.push(CodeLine {
            code,
            skeleton,
            segments,
        });
    }
    out
}

/// Split a line on the statement separators `;` `{` `}` that sit OUTSIDE string
/// literals — located in the skeleton, then applied to both strings by char
/// index (their byte lengths can differ, since blanking a multi-byte char in the
/// skeleton shortens it). Braces count as separators so a one-line hashtable
/// (`s3 = @{ bucket = "x"; region = "y" }`) yields its keys as statements.
fn split_statements(code: &str, skeleton: &str) -> Vec<CodeLine> {
    const SEPARATORS: [char; 3] = [';', '{', '}'];
    let sk: Vec<char> = skeleton.chars().collect();
    if !sk.iter().any(|c| SEPARATORS.contains(c)) {
        return Vec::new();
    }
    let cd: Vec<char> = code.chars().collect();
    debug_assert_eq!(
        cd.len(),
        sk.len(),
        "code and skeleton must stay char-aligned"
    );

    let mut out = Vec::new();
    let mut start = 0;
    for end in sk
        .iter()
        .enumerate()
        .filter(|(_, c)| SEPARATORS.contains(c))
        .map(|(i, _)| i)
        .chain(std::iter::once(sk.len()))
    {
        if end > start {
            out.push(CodeLine::leaf(
                cd[start..end].iter().collect(),
                sk[start..end].iter().collect(),
            ));
        }
        start = end + 1;
    }
    out
}

/// The `<name> = @{ … }` hashtable block. Scoping to it matters: a `bucket =`
/// (or `server_type_override =`) key in any block placed above `<name>` would
/// otherwise silently become what is validated.
fn named_block<'a>(lines: &'a [CodeLine], name: &str) -> Vec<&'a CodeLine> {
    let start = lines
        .iter()
        .position(|l| {
            // `strip_prefix` + `=`, not `starts_with(name)` — otherwise a decoy
            // `s3_archive = @{` above the real `s3` block matches first.
            l.skeleton
                .trim_start()
                .strip_prefix(name)
                .is_some_and(|rest| rest.trim_start().starts_with('='))
                && l.skeleton.contains("@{")
        })
        .unwrap_or_else(|| panic!("install.ps1 must have a `{name} = @{{` default block"));

    let mut depth = 0i32;
    let mut block = Vec::new();
    for line in &lines[start..] {
        depth += line.skeleton.matches('{').count() as i32;
        depth -= line.skeleton.matches('}').count() as i32;
        block.push(line);
        if depth <= 0 {
            return block;
        }
    }
    panic!("install.ps1 `{name} = @{{` block is never closed");
}

/// The `s3 = @{ … }` hashtable (thin wrapper over [`named_block`]).
fn s3_block(lines: &[CodeLine]) -> Vec<&CodeLine> {
    named_block(lines, "s3")
}

/// Value of a `key = "value"` line. `split_once` — not `split('=')` — so a value
/// that itself contains `=` (base64 padding, a query string) survives.
fn ps_value(block: &[&CodeLine], block_name: &str, key: &str) -> String {
    let stmt = block
        .iter()
        .flat_map(|l| l.statements())
        .find(|l| {
            let t = l.skeleton.trim_start();
            t.starts_with(key) && t[key.len()..].trim_start().starts_with('=')
        })
        .unwrap_or_else(|| panic!("install.ps1 {block_name} block has no `{key} = ...` default"));

    let raw = stmt
        .code
        .split_once('=')
        .expect("the find predicate already proved an `=` is present")
        .1
        .trim();

    // Both quote styles are valid PowerShell; strip one matching pair only, so a
    // malformed `"""x"""` fails the comparison instead of being tidied away.
    for q in ['"', '\''] {
        if raw.len() >= 2 && raw.starts_with(q) && raw.ends_with(q) {
            return raw[1..raw.len() - 1].to_string();
        }
    }
    raw.to_string()
}

#[test]
fn install_script_s3_defaults_match_the_binary_defaults() {
    let lines = code_lines(&install_script());
    let block = s3_block(&lines);
    let want = Config::default().s3;

    assert_eq!(
        ps_value(&block, "s3", "bucket"),
        want.bucket,
        "install.ps1 default S3 bucket drifted from Config::default()"
    );
    assert_eq!(
        ps_value(&block, "s3", "region"),
        want.region,
        "install.ps1 default S3 region drifted from Config::default()"
    );
    assert_eq!(
        ps_value(&block, "s3", "endpoint"),
        want.endpoint,
        "install.ps1 default S3 endpoint drifted from Config::default()"
    );
}

/// #353: the script's `hetzner.server_type_override` default must match the
/// binary default (empty = "auto"). The old script default `cx23` was BOTH a
/// deprecated Hetzner type AND — under the old `default_server_type` name —
/// dead config; pinning it to `Config::default()` stops it silently drifting
/// back to a forced type.
#[test]
fn install_script_hetzner_server_type_override_matches_the_binary_default() {
    let lines = code_lines(&install_script());
    let block = named_block(&lines, "hetzner");
    let want = Config::default().hetzner.server_type_override;

    assert_eq!(
        ps_value(&block, "hetzner", "server_type_override"),
        want,
        "install.ps1 default hetzner.server_type_override drifted from Config::default() \
         (empty = auto-size by endpoint count)"
    );
}

/// #353: no deprecated Hetzner `cx*` server type (renamed to `cpx*` in
/// `de4df3e9`) may appear in EXECUTABLE script lines. Comments are exempt by
/// design — install.ps1 documents why the value changed.
#[test]
fn install_script_never_references_a_deprecated_cx_server_type() {
    let lines = code_lines(&install_script());
    for (i, line) in lines.iter().enumerate() {
        let line_no = i + 1;
        for dead in ["cx23", "cx33", "cx43"] {
            assert!(
                !line.code.contains(dead),
                "install.ps1:{line_no} names the deprecated Hetzner type `{dead}` \
                 in executable code: {}",
                line.code
            );
        }
    }
}

/// Oracle 2 — the region-derived shape. Guards the copy-paste slip that mirrors
/// the same wrong value into BOTH config.rs and the script, which oracle 1
/// cannot see.
#[test]
fn binary_defaults_are_internally_consistent_with_the_region() {
    let want = Config::default().s3;

    assert_eq!(
        want.region, STANDARD_S3_REGION,
        "Config::default() drifted from STANDARD_S3_REGION"
    );
    assert_eq!(
        want.endpoint,
        format!("https://{}.your-objectstorage.com", want.region),
        "S3 endpoint host must be the configured region's — Hetzner buckets are region-bound"
    );
    assert!(
        want.bucket.ends_with(&format!("-{}", want.region)),
        "S3 bucket `{}` must carry the `-{}` region suffix — buckets are region-bound, \
         and a name without it was the deleted nbg1 bucket (#348)",
        want.bucket,
        want.region
    );
}

/// The deleted nbg1 bucket must not reappear in EXECUTABLE script lines.
/// Comments are exempt by design — install.ps1 documents why the value changed.
#[test]
fn install_script_never_references_the_deleted_nbg1_bucket() {
    let standard_bucket = Config::default().s3.bucket;
    let lines = code_lines(&install_script());

    // Positive control: without it, anything that reduced `code_lines` to blanks
    // (an unterminated block comment, the defaults moving to a JSON template)
    // would leave this test green while checking nothing at all.
    assert!(
        lines.iter().any(|l| l.code.contains(&standard_bucket)),
        "no executable line names `{standard_bucket}` — the scan below is checking nothing"
    );

    for (i, line) in lines.iter().enumerate() {
        let line_no = i + 1;
        let code = &line.code;
        assert!(
            !code.contains("nbg1"),
            "install.ps1:{line_no} names the degraded nbg1 region in executable code: {code}"
        );
        // Every `restreamer-chunks…` occurrence must be the standard bucket
        // EXACTLY — `-hel1` is as wrong as the bare deleted name.
        let mut rest = code.as_str();
        while let Some(at) = rest.find("restreamer-chunks") {
            let from = &rest[at..];
            assert!(
                from.starts_with(&standard_bucket),
                "install.ps1:{line_no} references a non-standard bucket \
                 (standard is `{standard_bucket}`): {code}"
            );
            rest = &from["restreamer-chunks".len()..];
        }
    }
}

/// #482: CI uploads the server program and copies the chunks of a red run. Both
/// must use the bucket the boxes use. A workflow left behind by a move would
/// upload into a bucket nobody reads, and nothing would turn red.
#[test]
fn ci_uses_the_bucket_of_the_binary_defaults() {
    let want = Config::default().s3.bucket;
    let ci = ci_workflow();

    let named: Vec<&str> = ci
        .lines()
        .filter_map(|l| l.strip_prefix("  S3_BUCKET: "))
        .map(str::trim)
        .collect();
    assert_eq!(
        named,
        [want.as_str()],
        "ci.yml must set S3_BUCKET once, at the top, to the bucket of Config::default()"
    );

    let mut addresses = 0;
    for (i, line) in ci.lines().enumerate() {
        if line.trim_start().starts_with('#') {
            continue;
        }
        for (at, scheme) in line.match_indices("s3://") {
            addresses += 1;
            assert!(
                line[at + scheme.len()..].starts_with("${S3_BUCKET}/"),
                "ci.yml:{} names a bucket by hand instead of ${{S3_BUCKET}}: {}",
                i + 1,
                line.trim()
            );
        }
    }
    assert!(
        addresses > 0,
        "ci.yml has no s3:// address, so the check above checks nothing"
    );
}

/// True if a `-LocalPort <port>` flag on this line names EXACTLY `port`. Reads
/// the `skeleton` (string interiors blanked), so a port inside a string literal
/// cannot count; matches the flag case-insensitively and its value after either
/// a space or a `:`, quoted or not; and stops at the first non-digit so a longer
/// number (`89101`) is NOT a false match for `8910`.
fn has_local_port(skeleton: &str, port: u16) -> bool {
    const FLAG: &str = "-localport";
    let lower = skeleton.to_ascii_lowercase();
    let mut from = 0;
    while let Some(at) = lower[from..].find(FLAG) {
        let after = &skeleton[from + at + FLAG.len()..];
        let value = after
            .trim_start_matches(|c: char| c == ':' || c.is_whitespace())
            .trim_start_matches(['"', '\'']);
        let digits: String = value.chars().take_while(|c| c.is_ascii_digit()).collect();
        if digits.parse::<u32>() == Ok(u32::from(port)) {
            return true;
        }
        from += at + FLAG.len();
    }
    false
}

/// True if an EXECUTABLE `New-NetFirewallRule` statement opens inbound TCP on
/// `port` with an Allow action. Matches on `skeleton`, not `code`, so a rule that
/// only appears inside a comment (stripped by `code_lines`) or inside a string
/// literal (blanked in the skeleton) cannot satisfy it — it must be live code.
fn declares_inbound_tcp_allow_rule(lines: &[CodeLine], port: u16) -> bool {
    lines.iter().any(|l| {
        let sk = &l.skeleton;
        sk.contains("New-NetFirewallRule")
            && sk.contains("-Protocol TCP")
            && sk.contains("-Direction Inbound")
            && sk.contains("-Action Allow")
            && has_local_port(sk, port)
    })
}

/// The `-DisplayName "value"` of a firewall statement, read from `code` (the
/// value lives inside a string literal, which `skeleton` blanks). `None` if the
/// line has no `-DisplayName` or an unterminated literal.
fn firewall_display_name(code: &str) -> Option<String> {
    let idx = code.find("-DisplayName")?;
    let rest = code[idx + "-DisplayName".len()..].trim_start();
    let mut chars = rest.chars();
    let quote = chars.next().filter(|&c| c == '"' || c == '\'')?;
    let mut name = String::new();
    for c in chars {
        if c == quote {
            return Some(name);
        }
        name.push(c);
    }
    None
}

/// #108: a fresh install must open the LAN-facing ports itself. Windows' default
/// inbound policy blocks unsolicited TCP, so without these rules the dashboard
/// (8910) is unreachable from other hosts and remote OBS cannot push RTMP (1234)
/// — verified live on stream.lan, where only an 8910 rule (from the CI deploy's
/// own block) existed and 1234 had no rule at all.
#[test]
fn install_script_opens_firewall_for_dashboard_and_rtmp_ports() {
    let lines = code_lines(&install_script());
    assert!(
        declares_inbound_tcp_allow_rule(&lines, 8910),
        "install.ps1 must declare an inbound TCP Allow firewall rule for the \
         dashboard/API port 8910 (LAN access is blocked without it, #108)"
    );
    assert!(
        declares_inbound_tcp_allow_rule(&lines, 1234),
        "install.ps1 must declare an inbound TCP Allow firewall rule for the \
         RTMP ingest port 1234 (remote OBS push is blocked without it, #108)"
    );
}

/// The firewall rules must be idempotent — re-running the installer (redeploys
/// are routine) must not stack duplicate rules. The proven pattern is a
/// `Remove-NetFirewallRule` for the SAME DisplayName BEFORE each
/// `New-NetFirewallRule` — this asserts that pairing per-name-and-order, not a
/// mere count parity (which a stray Remove or a wrong-name Remove could satisfy).
#[test]
fn install_script_firewall_rules_are_idempotent() {
    let lines = code_lines(&install_script());

    let new_rules: Vec<(usize, String)> = lines
        .iter()
        .enumerate()
        .filter(|(_, l)| l.skeleton.contains("New-NetFirewallRule"))
        .filter_map(|(i, l)| firewall_display_name(&l.code).map(|name| (i, name)))
        .collect();

    assert!(
        new_rules.len() >= 2,
        "expected at least 2 named New-NetFirewallRule statements (8910 + 1234), \
         found {}",
        new_rules.len()
    );

    for (new_idx, name) in &new_rules {
        let removed_before = lines[..*new_idx].iter().any(|l| {
            l.skeleton.contains("Remove-NetFirewallRule")
                && firewall_display_name(&l.code).as_deref() == Some(name.as_str())
        });
        assert!(
            removed_before,
            "New-NetFirewallRule \"{name}\" must be preceded by a Remove-NetFirewallRule \
             for the SAME DisplayName so re-running install.ps1 does not stack duplicates"
        );
    }
}

/// The value of a `-Priority` flag on this skeleton line, read as an EXACT
/// number (stops at the first non-digit, so `-Priority 44` is 44, never 4).
/// Accepts PowerShell's `-Priority 4` and `-Priority:4` forms.
fn task_priority(skeleton: &str) -> Option<u32> {
    const FLAG: &str = "-priority";
    let lower = skeleton.to_ascii_lowercase();
    let at = lower.find(FLAG)?;
    let value = skeleton[at + FLAG.len()..].trim_start_matches([':', ' ']);
    let digits: String = value.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// For each registration of the `RestreamerGUI` task (`Register-ScheduledTask
/// -TaskName $TaskName`), the `-Priority` of the settings it registers: the
/// nearest `New-ScheduledTaskSettingsSet` above it. `None` = no `-Priority`,
/// i.e. Task Scheduler's default 7 (BelowNormal).
fn restreamer_task_priorities(lines: &[CodeLine]) -> Vec<Option<u32>> {
    lines
        .iter()
        .enumerate()
        .filter(|(_, l)| {
            l.skeleton.contains("Register-ScheduledTask")
                && l.skeleton.contains("-TaskName $TaskName")
        })
        .map(|(i, _)| {
            lines[..i]
                .iter()
                .rev()
                .find(|l| l.skeleton.contains("New-ScheduledTaskSettingsSet"))
                .and_then(|l| task_priority(&l.skeleton))
        })
        .collect()
}

fn assert_task_runs_at_normal_priority(text: &str, file: &str) {
    let lines = code_lines(text);
    assert!(
        lines
            .iter()
            .any(|l| l.code.contains("$TaskName = \"RestreamerGUI\"")),
        "{file} must name the task RestreamerGUI"
    );
    let priorities = restreamer_task_priorities(&lines);
    assert!(
        !priorities.is_empty(),
        "{file} must register the RestreamerGUI task"
    );
    assert!(
        priorities.iter().all(|p| *p == Some(4)),
        "{file} registers RestreamerGUI with task priorities {priorities:?}; every registration \
         must pass `New-ScheduledTaskSettingsSet ... -Priority 4` (Normal). Task Scheduler's \
         default 7 runs the app BelowNormal, so every Normal-or-higher thread on the box \
         preempts the RTMP ingest (#368)"
    );
}

#[test]
fn task_priority_reads_the_exact_flag_value() {
    assert_eq!(
        task_priority("$s = New-ScheduledTaskSettingsSet -Priority 4"),
        Some(4)
    );
    assert_eq!(
        task_priority("$s = New-ScheduledTaskSettingsSet -priority:4 -X"),
        Some(4)
    );
    assert_eq!(
        task_priority("$s = New-ScheduledTaskSettingsSet -Priority 44"),
        Some(44)
    );
    assert_eq!(
        task_priority("$s = New-ScheduledTaskSettingsSet -StartWhenAvailable"),
        None
    );
}

/// #368 design test (v): a fresh install runs Restreamer at Normal priority.
#[test]
fn install_script_registers_the_task_at_normal_priority() {
    assert_task_runs_at_normal_priority(&install_script(), "scripts/install.ps1");
}

/// #368 / #417: stream.lan runs Linux since 22.10.2026. The CI deploy no
/// longer registers a scheduled task: it installs the .deb and starts its
/// `restreamer` user unit, so the app's priority is the packaged unit's. The
/// deploy must use that unit, and the unit must not lower the priority.
#[test]
fn ci_deploy_runs_the_packaged_unit_at_normal_priority() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let ci = ci_workflow();
    let start = ci
        .find("\n  deploy-stream-lan:\n")
        .expect("ci.yml must have the deploy-stream-lan job");
    let end = ci[start..]
        .find("\n  e2e-streaming-test:\n")
        .map(|e| start + e)
        .expect("e2e-streaming-test must follow deploy-stream-lan");
    let deploy = &ci[start..end];
    for needle in ["sudo -n dpkg -i", "systemctl --user start restreamer"] {
        assert!(
            deploy.contains(needle),
            "deploy-stream-lan must run `{needle}`"
        );
    }
    assert!(
        !deploy.contains("Register-ScheduledTask"),
        "deploy-stream-lan runs on Linux: the RestreamerGUI task is gone, the user unit replaces it"
    );

    let unit = std::fs::read_to_string(root.join("src-tauri/linux/restreamer.service"))
        .expect("src-tauri/linux/restreamer.service must be readable");
    for line in unit.lines().map(str::trim) {
        if let Some(v) = line.strip_prefix("Nice=") {
            let nice: i32 = v.trim().parse().expect("Nice= must be a number");
            assert!(
                nice <= 0,
                "the unit lowers Restreamer's priority (Nice={nice}); OBS then wins every CPU tie (#368)"
            );
        }
        if let Some(v) = line.strip_prefix("CPUSchedulingPolicy=") {
            assert!(
                !matches!(v.trim(), "idle" | "batch"),
                "the unit runs Restreamer as CPUSchedulingPolicy={v} (#368)"
            );
        }
        assert!(
            !line.starts_with("IOSchedulingClass=idle"),
            "the unit gives Restreamer idle I/O priority (#368)"
        );
    }
}

fn install_script() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/install.ps1");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("scripts/install.ps1 must be readable at {path:?}: {e}"))
}

fn ci_workflow() -> String {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows/ci.yml");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("ci.yml must be readable at {path:?}: {e}"))
        // A Windows checkout has CRLF line ends.
        .replace("\r\n", "\n")
}
