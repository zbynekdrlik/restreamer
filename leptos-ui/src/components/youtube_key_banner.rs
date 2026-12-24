//! #476: names every YouTube endpoint whose key has a fixed resolution. With
//! the backup ingest on, YouTube breaks the finished video of such a key after
//! a dropout, so the backup does not start for it and the operator has to
//! replace the key.

use crate::api::{self, YoutubeKeySetting};
use gloo_timers::callback::Interval;
use leptos::prelude::*;
use leptos::task::spawn_local;

/// The server keeps its answer for 10 minutes too.
const POLL_MS: u32 = 600_000;

/// `YT-BB-RTMP (2160p 30fps), ...`, or `None` when no key is fixed.
fn fixed_keys(settings: &[YoutubeKeySetting]) -> Option<String> {
    let names: Vec<String> = settings
        .iter()
        .filter(|s| s.verdict == "fixed")
        .map(|s| format!("{} ({})", s.alias, s.setting.as_deref().unwrap_or("?")))
        .collect();
    (!names.is_empty()).then(|| names.join(", "))
}

#[component]
pub fn YoutubeKeyBanner() -> impl IntoView {
    let settings = RwSignal::new(Vec::<YoutubeKeySetting>::new());
    let load = move || {
        spawn_local(async move {
            if let Ok(s) = api::youtube_key_settings().await {
                // The dashboard may be gone by the time YouTube has answered.
                let _ = settings.try_set(s);
            }
        });
    };
    load();
    let interval = StoredValue::new_local(Some(Interval::new(POLL_MS, load)));
    on_cleanup(move || {
        let _ = interval.try_update_value(|i| i.take());
    });

    view! {
        {move || fixed_keys(&settings.get()).map(|names| view! {
            <div class="banner banner--warn" role="alert" data-testid="youtube-key-banner">
                {format!(
                    "\u{26A0}\u{FE0F} YouTube kľúč s pevným rozlíšením: {names}. Po výpadku záložného spojenia by sa na YouTube pokazilo video, preto sa záložné posielanie pre tento kľúč nespustí. V YouTube Studiu vytvor nový kľúč bez ručného nastavenia rozlíšenia, vyber ho pri vysielaní a vlož ho k výstupu v nastaveniach."
                )}
            </div>
        })}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(alias: &str, verdict: &str, setting: Option<&str>) -> YoutubeKeySetting {
        YoutubeKeySetting {
            endpoint_id: 1,
            alias: alias.into(),
            verdict: verdict.into(),
            setting: setting.map(str::to_string),
        }
    }

    #[test]
    fn names_only_the_fixed_keys() {
        let all = [
            s("A", "fixed", Some("2160p 30fps")),
            s("B", "variable", None),
            s("C", "unknown", None),
            s("D", "fixed", Some("1080p")),
        ];
        assert_eq!(
            fixed_keys(&all).as_deref(),
            Some("A (2160p 30fps), D (1080p)")
        );
        assert_eq!(fixed_keys(&all[1..3]), None);
        assert_eq!(fixed_keys(&[]), None);
    }
}
