//! Discord tells the owner one thing: the broadcast is lost, and once, that it
//! is back (#493, owner 31.12.2026: no results, no states, no "is fine again").
//! Everything else that an audit row can say stays on the dashboard.
//!
//! A loss is an output with a buffer that ran out of it: its viewers get
//! nothing, or the clip. The delivery server states it (`rescue_activated`,
//! `rescue_recovered`), its rows are mirrored into the audit channel, and the
//! audit writer shows every row to [`OutageNotifier::observe`]. An outage takes
//! several outputs at once, so all of them together are one [`Loss`].
//!
//! Two delivery mechanisms (#306): a **bot token** posting to the Discord REST
//! API (`channels/{id}/messages` with an `Authorization: Bot <token>` header; a
//! thread IS a channel) OR the original **webhook** POST (#261). Bot mode wins
//! when both are configured. Disabled when neither is set (the default). The
//! token / webhook URL are runtime secrets, never committed to the repo.

use std::collections::HashSet;
use std::time::Duration;

use crate::audit::{Action, AuditRow};
use crate::config::NotificationsConfig;

/// A single Discord alert ready to POST.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscordAlert {
    pub content: String,
}

/// What an audit row means for a loss of the broadcast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edge {
    /// An output used up its buffer.
    Lost,
    /// An output sends the program again.
    Back,
    /// The output is gone, was made anew or its source ended for good: its loss
    /// is over without a return.
    OutputOver,
    /// The delivery ended, and every loss in it.
    DeliveryOver,
}

fn edge(row: &AuditRow) -> Option<Edge> {
    match row.action {
        // An output without a buffer stops in every gap of a few seconds, while
        // the broadcast plays on from the buffers of the others.
        Action::RescueActivated if row.detail["fast"] == true => None,
        Action::RescueActivated => Some(Edge::Lost),
        Action::RescueRecovered => Some(Edge::Back),
        Action::EndpointAdded
        | Action::EndpointRemoved
        | Action::EndpointStartChunkUpdated
        | Action::EndpointSourceEnded => Some(Edge::OutputOver),
        // END edges only: a start request on a LIVE delivery reuses its
        // instance yet still records DeliveryStarted.
        Action::DeliveryStopped | Action::VpsDeleted => Some(Edge::DeliveryOver),
        _ => None,
    }
}

/// The loss the owner was told about, from its first output until the last one
/// is over.
#[derive(Debug, Default)]
struct Loss {
    /// The outputs (aliases) that are still out.
    out: HashSet<Option<String>>,
    /// One of them came back: the end of this loss is a return.
    returned: bool,
}

/// True when an event name belongs to the CI E2E test events, whose deliberate
/// outage edges must never reach the operator's alert channel (#311). The two
/// CI events are `E2E-Test` and `E2E-FB-Test` (ci.yml owns the names); the
/// robust rule is the `E2E-` prefix so a future CI event named the same way is
/// covered automatically.
pub fn is_e2e_event_name(name: &str) -> bool {
    name.starts_with("E2E-")
}

/// Discord REST API base for bot-token posting (#306). A thread is addressed
/// as a channel: `POST {base}/channels/{id}/messages`. Split out as a const so
/// tests can drive [`post_alert_bot`] against a local mock base.
const DISCORD_API_BASE: &str = "https://discord.com/api/v10";

/// Where an alert is delivered — bot token (#306) or webhook (#261).
#[derive(Debug, Clone, PartialEq, Eq)]
enum AlertSink {
    /// Bot token → REST API `channels/{id}/messages` with `Authorization: Bot`.
    Bot { token: String, channel_id: String },
    /// Legacy webhook URL → `{"content": ...}` POST.
    Webhook { url: String },
}

/// Discord notifier of a lost broadcast. Built from config; owned mutably by
/// the audit writer task, which calls [`observe`](Self::observe) on each row.
pub struct OutageNotifier {
    sink: AlertSink,
    client: reqwest::Client,
    loss: Loss,
}

impl OutageNotifier {
    /// Build from config; returns `None` (disabled) when no delivery mechanism
    /// is configured. Bot mode (#306) wins when both `discord_bot_token` and
    /// `discord_channel_id` are set; otherwise the webhook URL (#261) is used
    /// when set; otherwise disabled. All comparisons ignore surrounding
    /// whitespace so a blank-but-present field still counts as unset.
    pub fn from_config(cfg: &NotificationsConfig) -> Option<Self> {
        let token = cfg.discord_bot_token.trim();
        let channel_id = cfg.discord_channel_id.trim();
        let webhook = cfg.discord_webhook_url.trim();

        let sink = if !token.is_empty() && !channel_id.is_empty() {
            AlertSink::Bot {
                token: token.to_string(),
                channel_id: channel_id.to_string(),
            }
        } else if !webhook.is_empty() {
            AlertSink::Webhook {
                url: webhook.to_string(),
            }
        } else {
            return None;
        };

        Some(Self {
            sink,
            client: reqwest::Client::new(),
            loss: Loss::default(),
        })
    }

    /// Cheap pre-check: can this row begin or end a loss? The audit writer uses
    /// it to gate the (rare) event-name DB lookup that drives the #311
    /// suppression, so all other rows cost nothing.
    pub fn is_outage_relevant(&self, row: &AuditRow) -> bool {
        edge(row).is_some()
    }

    /// The message this row gives rise to, if any. HTTP-free, so it is directly
    /// unit-testable.
    ///
    /// `event_name` is the resolved name of `row.event_id` (the caller looks it
    /// up). A CI event (#311) is left out before the loss is touched, so it can
    /// neither open nor close a real one; `None` is never taken for one.
    pub fn observe(&mut self, row: &AuditRow, event_name: Option<&str>) -> Option<DiscordAlert> {
        let edge = edge(row)?;
        if event_name.is_some_and(is_e2e_event_name) {
            tracing::debug!(?edge, event_name, "outage notifier: a CI event (#311)");
            return None;
        }
        match edge {
            Edge::Lost => {
                let first = self.loss.out.is_empty();
                self.loss.out.insert(row.endpoint.clone());
                tracing::info!(endpoint = ?row.endpoint, first, "outage notifier: an output is lost");
                first.then(|| lost_alert(event_name, row.endpoint.as_deref()))
            }
            Edge::Back | Edge::OutputOver => {
                if !self.loss.out.remove(&row.endpoint) {
                    return None;
                }
                self.loss.returned |= edge == Edge::Back;
                let left = self.loss.out.len();
                tracing::info!(endpoint = ?row.endpoint, ?edge, left, "outage notifier: an output is no longer lost");
                if left > 0 {
                    return None;
                }
                let loss = std::mem::take(&mut self.loss);
                loss.returned.then(|| back_alert(event_name))
            }
            Edge::DeliveryOver => {
                self.loss = Loss::default();
                None
            }
        }
    }

    /// Fire-and-forget POST of the alert to Discord; never blocks the writer.
    /// Routes to the bot REST endpoint (#306) or the webhook (#261) per the
    /// configured [`AlertSink`].
    pub fn spawn_dispatch(&self, alert: DiscordAlert) {
        let client = self.client.clone();
        let sink = self.sink.clone();
        tokio::spawn(async move {
            let res = match &sink {
                AlertSink::Bot { token, channel_id } => {
                    post_alert_bot(&client, DISCORD_API_BASE, channel_id, token, &alert).await
                }
                AlertSink::Webhook { url } => post_alert(&client, url, &alert).await,
            };
            if let Err(e) = res {
                tracing::warn!("discord outage alert POST failed: {e}");
            }
        });
    }
}

fn lost_alert(event_name: Option<&str>, endpoint: Option<&str>) -> DiscordAlert {
    let first = endpoint.map_or(String::new(), |e| format!(" Prvý vypadol cieľ {e}."));
    let content = format!(
        "⚠️ Vysielanie vypadlo{}: zásoba streamu sa minula a diváci nevidia program.{first} \
         Ostatné ciele ukazuje panel Restreamera.",
        in_brackets(event_name)
    );
    DiscordAlert { content }
}

fn back_alert(event_name: Option<&str>) -> DiscordAlert {
    let content = format!("✅ Vysielanie opäť beží{}.", in_brackets(event_name));
    DiscordAlert { content }
}

fn in_brackets(event_name: Option<&str>) -> String {
    event_name.map_or(String::new(), |n| format!(" ({n})"))
}

/// POST a single alert to a Discord webhook URL (`{"content": ...}`), 10 s
/// timeout. Public so tests can drive it against a mock server.
pub async fn post_alert(
    client: &reqwest::Client,
    url: &str,
    alert: &DiscordAlert,
) -> reqwest::Result<()> {
    client
        .post(url)
        .json(&serde_json::json!({ "content": alert.content }))
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

/// POST a single alert via a Discord BOT TOKEN to `{api_base}/channels/{id}/
/// messages` (#306), with an `Authorization: Bot <token>` header and the same
/// `{"content": ...}` body, 10 s timeout. A thread is a channel, so `channel_id`
/// may be a thread id (the operator's alerts-snv thread). `api_base` is
/// [`DISCORD_API_BASE`] in production; tests pass a local mock base. Public so
/// tests can drive it against a mock server.
pub async fn post_alert_bot(
    client: &reqwest::Client,
    api_base: &str,
    channel_id: &str,
    token: &str,
    alert: &DiscordAlert,
) -> reqwest::Result<()> {
    client
        .post(format!("{api_base}/channels/{channel_id}/messages"))
        .header("Authorization", format!("Bot {token}"))
        .json(&serde_json::json!({ "content": alert.content }))
        .timeout(Duration::from_secs(10))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

#[cfg(test)]
#[path = "notify_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "notify_loss_tests.rs"]
mod loss_tests;
