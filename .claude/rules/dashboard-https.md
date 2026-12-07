---
paths:
  - "crates/rs-api/src/acme/**"
  - "src-tauri/linux/postinst"
  - "src-tauri/linux/60-restreamer-https.conf"
---

# Dashboard HTTPS on :443 (ACME DNS-01, #448)

Ported from fohmixer (fohmixer#17/#26): `cert.rs` (fohmixer `tls.rs`), `https.rs`,
`client.rs` (`acme.rs`), `cloudflare.rs`. Config `api.acme.*`, off by default. The
design and the Architektúra are on #448.

- **rustls has TWO providers compiled in** (ring, and aws-lc-rs through rust-s3, #207).
  Then `ClientConfig::builder()` / `ServerConfig::builder()` cannot pick one and PANIC
  ("Could not automatically determine the process-level CryptoProvider"). instant-acme's
  default client calls it, so `Acme::builder` installs ring first. Build every config of
  your own with `builder_with_provider(ring)`. axum-server uses `tls-rustls-no-provider`
  (its `tls-rustls` feature adds `rustls/aws-lc-rs`).
- **:443 on Linux is a sysctl, not setcap.** The GUI runs as a systemd `--user` unit (no
  `AmbientCapabilities` there). A file capability makes the process secure-exec
  (AT_SECURE): GLib then ignores `DBUS_SESSION_BUS_ADDRESS`, which risks the WebKitGTK
  operator window. The `.deb` ships `/usr/lib/sysctl.d/60-restreamer-https.conf`
  (`ip_unprivileged_port_start=443`), applied by `postinst`. **Trade-off:** any local user
  of the box can then bind 443-1023 (the kiosk has one human user; accepted). `postrm`
  (`remove`/`purge`, never `upgrade`) writes the kernel default 1024 back. The script
  shape is pinned by `self_upgrade_tests::the_deb_lets_the_user_service_bind_443`.
- **Linux-only for now.** `key.pem` / `acme_account.json` are owner-only (0600) only on
  Unix (`cert.rs` `write_atomic`). On Windows `api.acme.enabled` is refused:
  `acme::platform_problem` turns the feature off with a `tls.problem` and binds nothing.
  Enabling it there needs an owner-only ACL on those files first.
- **The token is a file, never config.** `api.acme.token_file` (default
  `~/.config/restreamer/acme-cloudflare-token`, mode 600) is a PATH and is in both
  `READABLE_PATHS` lists (`config_redact.rs` and `config_redaction_tests.rs`). Errors
  name the path, never the content; `CfToken`'s Debug is `***`.
- **The old `api.tls` + `https_domain` redirect layer shares the router with :443.** Both
  TLS listeners layer `acme::https::OverTls` on it, and `https_redirect` passes such a
  request through (else every :443 page 308s to itself). The access gate on :443 is pinned
  end to end by `https_tests::the_access_gate_applies_through_the_tls_listener`.
- **Failure never touches :8910**: missing hostname / token file / unbindable port turn the
  feature off with one warning and `tls.problem` in `/api/v1/status`. A failed renewal
  keeps the served cert (1 min doubling to 6 h; check every 12 h; renew under 30 days).
- **Tests double only the external HTTP**: `acme/double.rs` (an RFC 8555 CA that checks JWS
  signatures and the TXT record) and `cloudflare_double.rs`. A loopback `http://127.0.0.1:`
  directory selects the plain-HTTP ACME client; anything else is the verified HTTPS one.
- **`cargo` inside a lane worktree** (`.claude/worktrees/<id>/`) resolves `src-tauri` to the
  MAIN checkout's workspace and refuses. Update `src-tauri/Cargo.lock` / `cargo check` it
  from a copy of the tree outside the repo directory.
