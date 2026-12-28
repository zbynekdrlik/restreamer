//! The outage banner (#263): which outputs are affected, what they send
//! meanwhile and when the broadcast returns, whether the delivery server
//! answers, and for 30 s that it is over. Calm on purpose: the state heals by
//! itself, red stays for what needs the operator. The wording is in
//! [`crate::outage`].

use crate::outage::{Notice, all_sending, notice};
use crate::store::DashboardStore;
use gloo_timers::callback::Timeout;
use leptos::prelude::*;

const RESTORED_SHOWN_MS: u32 = 30_000;

#[component]
pub fn OutageBanner() -> impl IntoView {
    let store = use_context::<DashboardStore>().expect("DashboardStore in context");
    let shown = Memo::new(move |_| {
        store
            .delivery
            .with(|d| notice(d, store.server_silent_secs.get()))
    });

    let restored = RwSignal::new(false);
    // Parked in the owner's arena, so it is cancelled with the component (#343).
    let timer = StoredValue::new_local(None::<Timeout>);
    Effect::new(move |was_out: Option<bool>| {
        let out = shown.with(|n| *n != Notice::None);
        if out {
            restored.set(false);
        } else if was_out == Some(true) && store.delivery.with_untracked(all_sending) {
            restored.set(true);
            timer.set_value(Some(Timeout::new(RESTORED_SHOWN_MS, move || {
                restored.try_set(false);
            })));
        }
        out
    });

    view! {
        {move || match shown.get() {
            Notice::None => None,
            Notice::Outage { headline, lines } => Some(
                view! {
                    <div class="banner banner--recovering" role="status">
                        {headline}
                        <ul class="banner__lines">
                            {lines.into_iter().map(|l| view! { <li>{l}</li> }).collect_view()}
                        </ul>
                    </div>
                }
                .into_any(),
            ),
            Notice::ServerSilent(text) => Some(
                view! {
                    <div
                        class="banner banner--warn"
                        role="status"
                        data-testid="server-silent-banner"
                    >
                        {text}
                    </div>
                }
                .into_any(),
            ),
        }}
        <Show when=move || restored.get()>
            <div class="banner banner--restored" role="status">
                "Výpadok skončil, všetky výstupy opäť vysielajú."
            </div>
        </Show>
    }
}
