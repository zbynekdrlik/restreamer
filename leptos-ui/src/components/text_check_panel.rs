//! Grammar mistakes in the titles and descriptions of our broadcasts (#83):
//! what is wrong, where to correct it, and a way to say it is no mistake.
//! The wording is in [`crate::text_check`].

use leptos::prelude::*;
use wasm_bindgen_futures::spawn_local;

use crate::api::{self, Mistake, TextCheck, WrongText};
use crate::store::DashboardStore;
use crate::text_check::{problems, summary};

const REFRESH_MS: u32 = 60_000;

/// `HH:MM` of an RFC 3339 time, in the browser's time zone.
fn local_hm(at: &str) -> String {
    let date = js_sys::Date::new(&at.into());
    format!("{:02}:{:02}", date.get_hours(), date.get_minutes())
}

fn refresh(check: RwSignal<TextCheck>) {
    spawn_local(async move {
        match api::get_text_check().await {
            Ok(now) => {
                check.try_set(now);
            }
            Err(e) => leptos::logging::warn!("text check: {e}"),
        }
    });
}

/// Nothing on a box that does not check.
#[component]
pub fn TextCheckPanel() -> impl IntoView {
    let check = RwSignal::new(TextCheck::default());
    refresh(check);
    crate::utils::interval_until_disposed(REFRESH_MS, move || refresh(check));

    move || {
        let now = check.get();
        now.enabled.then(|| {
            let at = now.checked_at.as_deref().map(local_hm);
            let summary = summary(&now, at.as_deref());
            let problems = problems(&now);
            view! {
                <section class="text-check" data-testid="text-check">
                    <h3>"Preklepy na YouTube"</h3>
                    {now
                        .broadcasts
                        .into_iter()
                        .map(|text| view! { <Text text check /> })
                        .collect_view()}
                    {problems
                        .into_iter()
                        .map(|line| view! { <p class="text-check__problem">{line}</p> })
                        .collect_view()}
                    <p class="text-check__summary">{summary}</p>
                </section>
            }
        })
    }
}

#[component]
fn Text(text: WrongText, check: RwSignal<TextCheck>) -> impl IntoView {
    let studio = format!("https://studio.youtube.com/video/{}/edit", text.id);
    view! {
        <div class="text-check__text" data-testid="text-check-text">
            <p class="text-check__where">
                {text.channel}
                {text.live.then_some(" · naživo")}
            </p>
            <p class="text-check__title">{text.title}</p>
            <ul>
                {text
                    .mistakes
                    .into_iter()
                    .map(|mistake| view! { <Wrong mistake check /> })
                    .collect_view()}
            </ul>
            // The desktop window may not open a browser; there the name of the
            // channel says where to go.
            {(!api::is_tauri()).then(|| view! {
                <a data-testid="text-check-studio" href=studio target="_blank" rel="noopener">
                    "Opraviť v YouTube Studio"
                </a>
            })}
        </div>
    }
}

#[component]
fn Wrong(mistake: Mistake, check: RwSignal<TextCheck>) -> impl IntoView {
    let store = use_context::<DashboardStore>().expect("DashboardStore in context");
    let field = match mistake.field.as_str() {
        "title" => "názov",
        _ => "popis",
    };
    let wrong = mistake.wrong.clone();
    let ignore = move |_| {
        let wrong = wrong.clone();
        spawn_local(async move {
            if let Err(e) = api::ignore_mistake(&wrong).await {
                store.push_error("dashboard".into(), format!("Nedá sa uložiť: {e}"));
            }
            refresh(check);
        });
    };
    view! {
        <li>
            <span class="text-check__field">{field}</span>
            <del>{mistake.wrong}</del>
            " → "
            <ins>{mistake.right}</ins>
            <button data-testid="text-check-ignore" on:click=ignore>"Nie je chyba"</button>
        </li>
    }
}
