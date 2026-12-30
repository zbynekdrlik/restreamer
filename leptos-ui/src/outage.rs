//! What the operator reads during an outage (#263): which outputs are
//! affected, what each of them sends meanwhile, how long the return takes, and
//! whether the delivery server answers at all. Pure functions of the state the
//! page already holds; `components/outage_banner.rs` only draws them.

use crate::store::{DeliveryEndpointState, DeliveryState, EndpointLifecycle, any_attention};

/// The server's status pauses for about 40 s in an outage on its own (#288);
/// only a longer silence is worth a word.
const SERVER_SILENT_AFTER_SECS: u64 = 60;

/// What an affected output sends right now, worst first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sends {
    /// The platform gets no data (YouTube, #455).
    Nothing,
    /// The replacement clip.
    Clip,
    /// The signal is back, the buffer refills; the broadcast returns when full.
    Returning,
    /// The connection to the platform broke and is being made again.
    Reconnecting,
    /// The next chunk is late. The output still plays its buffer, or repeats
    /// the last picture for the few seconds until the outage begins.
    Waiting,
}

const WORST_FIRST: [Sends; 5] = [
    Sends::Nothing,
    Sends::Clip,
    Sends::Returning,
    Sends::Reconnecting,
    Sends::Waiting,
];

/// The content of the banner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    None,
    /// The next part of the broadcast is late, nothing more yet.
    Waiting(String),
    Outage {
        headline: String,
        lines: Vec<String>,
    },
    ServerSilent(String),
}

/// `None` for an output that is in no outage. Warm-up is none: the buffer
/// fills at the start of every broadcast.
fn sends(ep: &DeliveryEndpointState) -> Option<Sends> {
    match ep.lifecycle {
        EndpointLifecycle::Buffering
        | EndpointLifecycle::Rescue
        | EndpointLifecycle::Recovering => {}
        _ => return None,
    }
    match ep.delivery_mode.as_deref() {
        Some("warmup") => None,
        Some("silent") => Some(Sends::Nothing),
        Some("rescue") => Some(Sends::Clip),
        Some("recovering") => Some(Sends::Returning),
        Some("waiting") => Some(Sends::Waiting),
        _ if ep.stall_reason.as_deref() == Some("chunk_gap") => Some(Sends::Waiting),
        _ => Some(Sends::Reconnecting),
    }
}

/// `45 s`, `2 min`: whole minutes from one minute on, rounded up.
fn about(secs: u64) -> String {
    if secs < 60 {
        format!("{secs} s")
    } else {
        format!("{} min", secs.div_ceil(60))
    }
}

/// One line for all outputs that send the same. While the signal is missing,
/// the server's figure is not a countdown: it is how long the return takes
/// once the signal is back.
fn line(what: Sends, aliases: &str, eta_secs: Option<u64>) -> String {
    let after_signal = match eta_secs {
        Some(s) => format!("vysielanie sa vráti asi {} po obnovení signálu", about(s)),
        None => "vysielanie sa vráti po obnovení signálu".to_string(),
    };
    match what {
        Sends::Nothing => format!("{aliases}: neposiela sa nič, {after_signal}"),
        Sends::Clip => format!("{aliases}: beží náhradné video, {after_signal}"),
        Sends::Returning => match eta_secs {
            Some(s) => format!("{aliases}: vysielanie sa vracia, ešte asi {}", about(s)),
            None => format!("{aliases}: vysielanie sa vracia"),
        },
        Sends::Reconnecting => format!("{aliases}: spojenie sa obnovuje"),
        Sends::Waiting => format!("{aliases}: ďalšia časť vysielania mešká"),
    }
}

/// What to show for this state. A silent server comes first: everything else
/// on the page is then old. An output that needs the operator has its own red
/// (`any_attention`), and the calm outage text steps back for it.
pub fn notice(delivery: &DeliveryState, server_silent_secs: u64) -> Notice {
    if server_silent_secs >= SERVER_SILENT_AFTER_SECS {
        return Notice::ServerSilent(format!(
            "Server, ktorý posiela vysielanie ďalej, neodpovedá už {} min. Zvyčajne vypadol \
             internet v budove, skontrolujte pripojenie. Stav výstupov nižšie je spred výpadku.",
            server_silent_secs / 60
        ));
    }
    if any_attention(delivery) {
        return Notice::None;
    }
    let affected: Vec<_> = delivery
        .endpoints
        .iter()
        .filter_map(|ep| sends(ep).map(|what| (what, ep)))
        .collect();
    if affected.is_empty() {
        return Notice::None;
    }
    let out = affected
        .iter()
        .filter(|(w, _)| *w != Sends::Waiting)
        .count();
    if out == 0 {
        let aliases: Vec<_> = affected.iter().map(|(_, ep)| ep.alias.as_str()).collect();
        return Notice::Waiting(format!(
            "Ďalšia časť vysielania mešká ({}). Zvyčajne dobehne sama, netreba nič robiť.",
            aliases.join(", ")
        ));
    }
    let lines = WORST_FIRST
        .into_iter()
        .filter_map(|what| {
            let same: Vec<_> = affected
                .iter()
                .filter(|(w, _)| *w == what)
                .map(|(_, ep)| *ep)
                .collect();
            if same.is_empty() {
                return None;
            }
            let aliases: Vec<_> = same.iter().map(|ep| ep.alias.as_str()).collect();
            let eta = same.iter().filter_map(|ep| ep.rescue_eta_secs).max();
            Some(line(what, &aliases.join(", "), eta))
        })
        .collect();
    Notice::Outage {
        headline: format!(
            "Výpadok na {} z {} výstupov. Obnoví sa sám, netreba nič robiť.",
            out,
            delivery.endpoints.len()
        ),
        lines,
    }
}

/// Every output sends the broadcast: an outage that just ended is over for
/// good, not only replaced by a stop or a red output.
pub fn all_sending(delivery: &DeliveryState) -> bool {
    !delivery.endpoints.is_empty()
        && delivery
            .endpoints
            .iter()
            .all(|ep| ep.lifecycle == EndpointLifecycle::Live)
}

/// Whether an outage is on, so that its end can be announced. A late chunk
/// starts none, and does not end one that is on.
pub fn in_outage(now: &Notice, before: bool) -> bool {
    match now {
        Notice::None => false,
        Notice::Waiting(_) => before,
        Notice::Outage { .. } | Notice::ServerSilent(_) => true,
    }
}

/// For how long the delivery server has not answered. The host sends a
/// `PipelineState` every 2 s, but a `DeliveryStatus` only when the server
/// answered; `answered_ms` is when the last one came.
pub fn server_silent_secs(pipeline_state: &str, answered_ms: f64, now_ms: f64) -> u64 {
    if pipeline_state == "idle" {
        return 0;
    }
    // A negative difference (the clock was set back) saturates to 0.
    ((now_ms - answered_ms) / 1000.0) as u64
}

/// Where the count starts when the page connects, for the first time or again.
/// The time the page itself was cut off is no silence of the server. But a
/// silence already on the screen lasts until the server answers, else the
/// reconnect would announce the end of the outage.
pub fn answered_ms_on_connect(answered_ms: f64, silent_secs: u64, now_ms: f64) -> f64 {
    if silent_secs >= SERVER_SILENT_AFTER_SECS {
        answered_ms
    } else {
        now_ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ep(
        alias: &str,
        lifecycle: EndpointLifecycle,
        mode: &str,
        eta: Option<u64>,
    ) -> DeliveryEndpointState {
        DeliveryEndpointState {
            alias: alias.to_string(),
            lifecycle,
            delivery_mode: Some(mode.to_string()),
            rescue_eta_secs: eta,
            ..Default::default()
        }
    }

    fn delivery(endpoints: Vec<DeliveryEndpointState>) -> DeliveryState {
        DeliveryState {
            endpoints,
            ..Default::default()
        }
    }

    fn lines(d: &DeliveryState) -> Vec<String> {
        match notice(d, 0) {
            Notice::Outage { lines, .. } => lines,
            other => panic!("expected an outage, got {other:?}"),
        }
    }

    use EndpointLifecycle::{Attention, Buffering, Ended, Live, Pending, Recovering, Rescue};

    #[test]
    fn a_running_broadcast_says_nothing() {
        let d = delivery(vec![ep("YT", Live, "normal", None)]);
        assert_eq!(notice(&d, 0), Notice::None);
        assert_eq!(notice(&delivery(vec![]), 0), Notice::None);
        // Not up yet, and stopped on purpose: no outage either.
        let d = delivery(vec![
            ep("YT", Pending, "normal", None),
            ep("FB", Ended, "ended", None),
        ]);
        assert_eq!(notice(&d, 0), Notice::None);
    }

    #[test]
    fn the_filling_buffer_at_the_start_is_no_outage() {
        let d = delivery(vec![ep("YT", Recovering, "warmup", Some(60))]);
        assert_eq!(notice(&d, 0), Notice::None);
    }

    #[test]
    fn outputs_are_grouped_by_what_they_send_worst_first() {
        let d = delivery(vec![
            ep("RTMP", Buffering, "normal", None),
            ep("FB", Rescue, "rescue", Some(119)),
            ep("VK", Recovering, "recovering", Some(30)),
            ep("YT A", Rescue, "silent", Some(60)),
            ep("YT B", Rescue, "silent", Some(121)),
            ep("OK", Live, "normal", None),
        ]);
        assert_eq!(
            notice(&d, 0),
            Notice::Outage {
                headline: "Výpadok na 5 z 6 výstupov. Obnoví sa sám, netreba nič robiť."
                    .to_string(),
                lines: vec![
                    "YT A, YT B: neposiela sa nič, vysielanie sa vráti asi 3 min po obnovení signálu".to_string(),
                    "FB: beží náhradné video, vysielanie sa vráti asi 2 min po obnovení signálu".to_string(),
                    "VK: vysielanie sa vracia, ešte asi 30 s".to_string(),
                    "RTMP: spojenie sa obnovuje".to_string(),
                ],
            }
        );
    }

    /// Missing chunks are no broken connection and no replacement clip.
    #[test]
    fn a_late_part_of_the_broadcast_is_no_outage_yet() {
        let bridge = ep("Kiko", Rescue, "waiting", None);
        let mut gap = ep("YT", Buffering, "normal", None);
        gap.stall_reason = Some("chunk_gap".into());
        let live = ep("OK", Live, "normal", None);
        assert_eq!(
            notice(&delivery(vec![bridge.clone(), gap.clone(), live]), 0),
            Notice::Waiting(
                "Ďalšia časť vysielania mešká (Kiko, YT). Zvyčajne dobehne sama, netreba nič robiť."
                    .to_string()
            )
        );

        // Beside a real outage it is one of the lines, not one of the count.
        let silent = ep("FB", Rescue, "silent", None);
        assert_eq!(
            notice(&delivery(vec![bridge, gap, silent]), 0),
            Notice::Outage {
                headline: "Výpadok na 1 z 3 výstupov. Obnoví sa sám, netreba nič robiť."
                    .to_string(),
                lines: vec![
                    "FB: neposiela sa nič, vysielanie sa vráti po obnovení signálu".to_string(),
                    "Kiko, YT: ďalšia časť vysielania mešká".to_string(),
                ],
            }
        );
    }

    #[test]
    fn only_a_real_outage_has_an_end_to_announce() {
        let waiting = Notice::Waiting(String::new());
        assert!(!in_outage(&waiting, false));
        assert!(in_outage(&waiting, true));
        assert!(!in_outage(&Notice::None, true));
        assert!(in_outage(&Notice::ServerSilent(String::new()), false));
        let outage = Notice::Outage {
            headline: String::new(),
            lines: vec![],
        };
        assert!(in_outage(&outage, false));
    }

    #[test]
    fn a_missing_time_is_left_out() {
        let d = delivery(vec![
            ep("YT", Rescue, "silent", None),
            ep("VK", Recovering, "recovering", None),
        ]);
        assert_eq!(
            lines(&d),
            [
                "YT: neposiela sa nič, vysielanie sa vráti po obnovení signálu",
                "VK: vysielanie sa vracia",
            ]
        );
    }

    #[test]
    fn a_dead_output_without_a_mode_is_reconnecting() {
        let mut dead = ep("YT", Recovering, "", None);
        dead.delivery_mode = None;
        assert_eq!(lines(&delivery(vec![dead])), ["YT: spojenie sa obnovuje"]);
    }

    #[test]
    fn times_are_seconds_below_a_minute_and_whole_minutes_above() {
        assert_eq!(about(59), "59 s");
        assert_eq!(about(60), "1 min");
        assert_eq!(about(61), "2 min");
        assert_eq!(about(120), "2 min");
    }

    #[test]
    fn a_red_output_hides_the_calm_text() {
        let d = delivery(vec![
            ep("YT", Rescue, "silent", Some(120)),
            ep("FB", Attention, "normal", None),
        ]);
        assert_eq!(notice(&d, 0), Notice::None);
    }

    #[test]
    fn a_silent_server_is_said_from_a_minute_on_and_before_anything_else() {
        let d = delivery(vec![
            ep("YT", Rescue, "silent", Some(120)),
            ep("FB", Attention, "normal", None),
        ]);
        assert_eq!(notice(&d, 59), Notice::None);
        for (secs, says) in [(60, "už 1 min."), (119, "už 1 min."), (120, "už 2 min.")] {
            match notice(&d, secs) {
                Notice::ServerSilent(text) => assert!(text.contains(says), "{secs}: {text}"),
                other => panic!("{secs}: {other:?}"),
            }
        }
    }

    #[test]
    fn the_end_is_announced_only_when_every_output_sends() {
        let live = ep("YT", Live, "normal", None);
        assert!(all_sending(&delivery(vec![live.clone(), live.clone()])));
        assert!(!all_sending(&delivery(vec![
            live,
            ep("FB", Attention, "normal", None)
        ])));
        // A stopped broadcast has no outputs any more.
        assert!(!all_sending(&delivery(vec![])));
    }

    #[test]
    fn silence_counts_from_the_last_answer_and_only_while_delivering() {
        assert_eq!(server_silent_secs("streaming", 10_000.0, 75_900.0), 65);
        assert_eq!(server_silent_secs("idle", 10_000.0, 75_000.0), 0);
        assert_eq!(server_silent_secs("streaming", 80_000.0, 75_000.0), 0);
    }

    #[test]
    fn a_reconnected_page_counts_anew_unless_the_silence_is_on_the_screen() {
        assert_eq!(answered_ms_on_connect(0.0, 0, 900.0), 900.0);
        assert_eq!(answered_ms_on_connect(100.0, 59, 900.0), 900.0);
        assert_eq!(answered_ms_on_connect(100.0, 60, 900.0), 100.0);
    }
}
