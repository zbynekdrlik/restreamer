//! Endpoint configs management component reading from the global store.

use leptos::prelude::*;

use crate::api::{self, CUSTOM_RTMP, CreateEndpointBody, UpdateEndpointRequest};
use crate::store::DashboardStore;

/// Endpoints view: list, create, edit endpoint configurations.
#[component]
pub fn EndpointsView() -> impl IntoView {
    let store = use_context::<DashboardStore>().expect("DashboardStore not provided");
    let (error, set_error) = signal::<Option<String>>(None);
    let (new_alias, set_new_alias) = signal(String::new());
    let (new_type, set_new_type) = signal("YT_RTMP".to_string());
    let (new_key, set_new_key) = signal(String::new());
    // #444: server URL of a custom RTMP endpoint (field shown only for it).
    let (new_url, set_new_url) = signal(String::new());

    // Edit mode state
    let (editing_id, set_editing_id) = signal::<Option<i64>>(None);
    let (edit_alias, set_edit_alias) = signal(String::new());
    let (edit_type, set_edit_type) = signal(String::new());
    let (edit_key, set_edit_key) = signal(String::new());
    let (edit_url, set_edit_url) = signal(String::new());
    // #391: the API serves the key masked (`***` + last 4). The edit field
    // starts EMPTY (= keep the stored key) and shows the mask as a hint.
    let (edit_key_mask, set_edit_key_mask) = signal(String::new());
    let (edit_enabled, set_edit_enabled) = signal(false);
    let (edit_fast, set_edit_fast) = signal(false);
    let (saving, set_saving) = signal(false);
    let (show_edit_key, set_show_edit_key) = signal(false);

    // #199: OAuth grant linkage state for the edit form.
    let (grants, set_grants) = signal::<Vec<api::OAuthGrant>>(Vec::new());
    let (edit_oauth_id, set_edit_oauth_id) = signal::<Option<i64>>(None);
    let (edit_orig_oauth_id, set_edit_orig_oauth_id) = signal::<Option<i64>>(None);
    let (edit_suggest_none, set_edit_suggest_none) = signal(false);
    // #476: the resolution setting of each YouTube endpoint's key.
    let (key_settings, set_key_settings) = signal::<Vec<api::YoutubeKeySetting>>(Vec::new());
    // Set once the operator changes the OAuth dropdown, so a late-arriving
    // auto-suggest probe never overrides an explicit choice.
    let (edit_oauth_touched, set_edit_oauth_touched) = signal(false);

    // Refresh on mount
    Effect::new(move |_| {
        leptos::task::spawn_local(async move {
            if let Ok(eps) = api::list_endpoints().await {
                store.endpoints_list.set(eps);
            }
            // OAuth grants for the edit-dialog dropdown. Best-effort: absence
            // just leaves the dropdown with only the "(unlink)" option.
            if let Ok(g) = api::list_oauth_grants().await {
                set_grants.set(g);
            }
            if let Ok(k) = api::youtube_key_settings().await {
                set_key_settings.set(k);
            }
        });
    });

    let on_create = move |_| {
        let alias = new_alias.get();
        let stype = new_type.get();
        let key = new_key.get();
        let url = new_url.get();
        if alias.is_empty() || key.is_empty() {
            return;
        }
        if stype == CUSTOM_RTMP && url.trim().is_empty() {
            set_error.set(Some("Zadaj RTMP adresu servera".to_string()));
            return;
        }
        let body = CreateEndpointBody::new(&alias, &stype, &key, &url);
        leptos::task::spawn_local(async move {
            match api::create_endpoint(&body).await {
                Ok(_) => {
                    set_error.set(None);
                    set_new_alias.set(String::new());
                    set_new_key.set(String::new());
                    set_new_url.set(String::new());
                    if let Ok(eps) = api::list_endpoints().await {
                        store.endpoints_list.set(eps);
                    }
                }
                Err(e) => set_error.set(Some(e)),
            }
        });
    };

    let start_edit = move |ep: &api::EndpointConfig| {
        set_edit_alias.set(ep.alias.clone());
        set_edit_type.set(ep.service_type.clone());
        set_edit_key.set(String::new());
        set_edit_key_mask.set(ep.stream_key.clone());
        set_edit_url.set(ep.rtmp_url.clone());
        set_edit_enabled.set(ep.enabled);
        set_edit_fast.set(ep.is_fast);
        set_edit_orig_oauth_id.set(ep.youtube_oauth_id);
        set_edit_oauth_id.set(ep.youtube_oauth_id);
        set_edit_suggest_none.set(false);
        set_edit_oauth_touched.set(false);
        let id = ep.id;
        set_editing_id.set(Some(id));

        // #199 auto-suggest: for a YT endpoint with no current link, ask the
        // SERVER which grant uniquely owns this stream key (matching runs
        // server-side; the browser never receives the raw key inventory). Apply
        // the verdict only if the operator has not touched the dropdown and is
        // still editing THIS endpoint when the probe returns.
        if ep.service_type == "YT_RTMP" && ep.youtube_oauth_id.is_none() {
            leptos::task::spawn_local(async move {
                let Ok(s) = api::oauth_suggest(id).await else {
                    return;
                };
                if editing_id.get_untracked() != Some(id)
                    || edit_oauth_touched.get_untracked()
                    || edit_oauth_id.get_untracked().is_some()
                {
                    return;
                }
                // Only pre-select a grant that is actually in the dropdown
                // (guards against a grant deleted within the probe's TTL).
                if let Some(oid) = s.oauth_id {
                    if grants.get_untracked().iter().any(|g| g.id == oid) {
                        set_edit_oauth_id.set(Some(oid));
                    }
                }
                // Only hint "no grant owns this key" when every grant probed OK.
                set_edit_suggest_none.set(s.owners == 0 && s.probed_ok);
            });
        }
    };

    let cancel_edit = move |_| {
        set_editing_id.set(None);
        set_error.set(None);
        set_show_edit_key.set(false);
    };

    let save_edit = move |_| {
        let id = match editing_id.get() {
            Some(id) => id,
            None => return,
        };
        let alias = edit_alias.get();
        let stype = edit_type.get();
        let key = edit_key.get();
        let enabled = edit_enabled.get();
        let is_fast = edit_fast.get();
        // #444: only a custom RTMP endpoint carries a server URL.
        let rtmp_url = (stype == CUSTOM_RTMP).then(|| edit_url.get().trim().to_string());
        // Only a YT_RTMP endpoint carries an OAuth grant. If the operator
        // retyped a YT endpoint to another service, this also unlinks it
        // (None), never leaving a stray FK on a non-YT row.
        let oauth_id = if stype == "YT_RTMP" {
            edit_oauth_id.get()
        } else {
            None
        };
        let orig_oauth_id = edit_orig_oauth_id.get();

        if alias.is_empty() {
            set_error.set(Some("Alias cannot be empty".to_string()));
            return;
        }
        if rtmp_url.as_deref() == Some("") {
            set_error.set(Some("Zadaj RTMP adresu servera".to_string()));
            return;
        }

        set_saving.set(true);
        leptos::task::spawn_local(async move {
            let req = UpdateEndpointRequest {
                alias: Some(alias),
                service_type: Some(stype),
                // #391: an untouched (empty) key field keeps the stored key.
                stream_key: (!key.trim().is_empty()).then_some(key),
                enabled: Some(enabled),
                is_fast: Some(is_fast),
                rtmp_url,
            };
            match api::update_endpoint(id, &req).await {
                Ok(_) => {
                    // #199: persist the OAuth grant linkage only when it
                    // changed, so an unrelated save does not emit a spurious
                    // ConfigChanged audit row.
                    if oauth_id != orig_oauth_id {
                        if let Err(e) = api::link_endpoint_oauth(id, oauth_id).await {
                            set_error.set(Some(format!("OAuth link failed: {e}")));
                            // The PUT above already persisted; refresh so the
                            // card (and a subsequent Cancel) reflect committed
                            // state rather than stale pre-save values.
                            if let Ok(eps) = api::list_endpoints().await {
                                store.endpoints_list.set(eps);
                            }
                            set_saving.set(false);
                            return;
                        }
                    }
                    set_editing_id.set(None);
                    set_error.set(None);
                    set_show_edit_key.set(false);
                    if let Ok(eps) = api::list_endpoints().await {
                        store.endpoints_list.set(eps);
                    }
                }
                Err(e) => set_error.set(Some(format!("Update failed: {e}"))),
            }
            set_saving.set(false);
        });
    };

    view! {
        <div class="endpoints-tab">
            <h2>"Endpoint Configurations"</h2>

            {move || error.get().map(|e| view! {
                <div class="error-message">{e}</div>
            })}

            <div class="create-form">
                <input data-testid="endpoint-new-alias"
                    type="text"
                    placeholder="Alias (e.g. YouTube)"
                    prop:value=move || new_alias.get()
                    on:input=move |ev| set_new_alias.set(event_target_value(&ev))
                />
                <select data-testid="endpoint-new-type"
                    on:change=move |ev| set_new_type.set(event_target_value(&ev))
                >
                    <option value="YT_RTMP" selected=move || new_type.get() == "YT_RTMP">"YouTube RTMP"</option>
                    <option value="FB" selected=move || new_type.get() == "FB">"Facebook"</option>
                    <option value="VIMEO" selected=move || new_type.get() == "VIMEO">"Vimeo"</option>
                    <option value="INSTAGRAM" selected=move || new_type.get() == "INSTAGRAM">"Instagram"</option>
                    <option value="TEST_FILE" selected=move || new_type.get() == "TEST_FILE">"Test File"</option>
                    <option value="CUSTOM_RTMP" selected=move || new_type.get() == CUSTOM_RTMP>"Vlastná RTMP adresa"</option>
                </select>
                {move || (new_type.get() == CUSTOM_RTMP).then(|| view! {
                    <input
                        type="text"
                        data-testid="new-rtmp-url-input"
                        placeholder="RTMP adresa servera (rtmp://... alebo rtmps://...)"
                        prop:value=move || new_url.get()
                        on:input=move |ev| set_new_url.set(event_target_value(&ev))
                    />
                })}
                <input data-testid="endpoint-new-key"
                    type="text"
                    placeholder="Stream key..."
                    prop:value=move || new_key.get()
                    on:input=move |ev| set_new_key.set(event_target_value(&ev))
                />
                <button data-testid="endpoint-create" on:click=on_create>"Add Endpoint"</button>
            </div>

            <div class="endpoint-list">
                {move || store.endpoints_list.get().into_iter().map(|ep| {
                    let id = ep.id;
                    let enabled = ep.enabled;
                    let is_fast = ep.is_fast;
                    let alias = ep.alias.clone();
                    // #68: alias used by the live-delivery warning banner below.
                    let warn_alias = ep.alias.clone();
                    let service_type = ep.service_type.clone();
                    let ep_for_edit = ep.clone();

                    view! {
                        <div class="endpoint-card">
                            {move || {
                                if editing_id.get() == Some(id) {
                                    view! {
                                        <div class="endpoint-edit-form">
                                            <div class="edit-row">
                                                <label>"Alias"</label>
                                                <input data-testid="endpoint-edit-alias"
                                                    type="text"
                                                    prop:value=move || edit_alias.get()
                                                    on:input=move |ev| set_edit_alias.set(event_target_value(&ev))
                                                />
                                            </div>
                                            <div class="edit-row">
                                                <label>"Type"</label>
                                                <select data-testid="endpoint-edit-type"
                                                    on:change=move |ev| set_edit_type.set(event_target_value(&ev))
                                                >
                                                    <option value="YT_RTMP" selected=move || edit_type.get() == "YT_RTMP">"YouTube RTMP"</option>
                                                    <option value="FB" selected=move || edit_type.get() == "FB">"Facebook"</option>
                                                    <option value="VIMEO" selected=move || edit_type.get() == "VIMEO">"Vimeo"</option>
                                                    <option value="INSTAGRAM" selected=move || edit_type.get() == "INSTAGRAM">"Instagram"</option>
                                                    <option value="TEST_FILE" selected=move || edit_type.get() == "TEST_FILE">"Test File"</option>
                                                    <option value="CUSTOM_RTMP" selected=move || edit_type.get() == CUSTOM_RTMP>"Vlastná RTMP adresa"</option>
                                                </select>
                                            </div>
                                            {move || (edit_type.get() == CUSTOM_RTMP).then(|| view! {
                                                <div class="edit-row">
                                                    <label>"RTMP adresa"</label>
                                                    <input
                                                        type="text"
                                                        data-testid="edit-rtmp-url-input"
                                                        placeholder="rtmp://... alebo rtmps://..."
                                                        prop:value=move || edit_url.get()
                                                        on:input=move |ev| set_edit_url.set(event_target_value(&ev))
                                                    />
                                                </div>
                                            })}
                                            <div class="edit-row">
                                                <label>"Stream Key"</label>
                                                <div class="key-input-wrapper">
                                                    <input
                                                        type=move || if show_edit_key.get() { "text" } else { "password" }
                                                        data-testid="edit-key-input"
                                                        placeholder=move || format!("unchanged ({})", edit_key_mask.get())
                                                        prop:value=move || edit_key.get()
                                                        on:input=move |ev| set_edit_key.set(event_target_value(&ev))
                                                    />
                                                    <button data-testid="endpoint-edit-key-toggle"
                                                        type="button"
                                                        class="toggle-key-btn"
                                                        on:click=move |_| set_show_edit_key.set(!show_edit_key.get())
                                                    >
                                                        {move || if show_edit_key.get() { "Hide" } else { "Show" }}
                                                    </button>
                                                </div>
                                            </div>
                                            {
                                                // #68: an in-place key edit is inert while the
                                                // endpoint is attached to a live delivery (the
                                                // live task snapshots its config at spawn). Warn
                                                // and point to the guided "Change Key" flow.
                                                let warn_alias = warn_alias.clone();
                                                move || {
                                                    let d = store.delivery.get();
                                                    let is_live = (d.status == "running"
                                                        || d.status == "delivering")
                                                        && d.endpoints.iter().any(|e| e.alias == warn_alias);
                                                    is_live.then(|| view! {
                                                        <div class="edit-live-warning" data-testid="edit-live-warning">
                                                            "This endpoint is live. Saving a new key here only takes effect after remove + re-add \u{2014} use the \"Key\" button on the dashboard endpoint for a guided one-click change."
                                                        </div>
                                                    })
                                                }
                                            }
                                            {
                                                // #199: OAuth grant link/unlink — YT_RTMP only.
                                                move || (edit_type.get() == "YT_RTMP").then(|| view! {
                                                    <div class="edit-row">
                                                        <label>"OAuth grant"</label>
                                                        <select
                                                            class="edit-oauth-select"
                                                            data-testid="edit-oauth-select"
                                                            on:change=move |ev| {
                                                                let v = event_target_value(&ev);
                                                                set_edit_oauth_id.set(v.parse::<i64>().ok());
                                                                set_edit_suggest_none.set(false);
                                                                set_edit_oauth_touched.set(true);
                                                            }
                                                        >
                                                            <option value="" prop:selected=move || edit_oauth_id.get().is_none()>
                                                                "(unlink)"
                                                            </option>
                                                            {move || grants.get().into_iter().map(|g| {
                                                                let gid = g.id;
                                                                let ch = g.channel_id.clone().unwrap_or_default();
                                                                let text = if ch.is_empty() {
                                                                    g.label.clone()
                                                                } else {
                                                                    format!("{} ({ch})", g.label)
                                                                };
                                                                // Reactive per-option `selected`: each grant option
                                                                // self-selects when it renders AND re-selects when the
                                                                // auto-suggest updates `edit_oauth_id` after open.
                                                                view! {
                                                                    <option
                                                                        value=gid.to_string()
                                                                        prop:selected=move || edit_oauth_id.get() == Some(gid)
                                                                    >
                                                                        {text}
                                                                    </option>
                                                                }
                                                            }).collect::<Vec<_>>()}
                                                        </select>
                                                    </div>
                                                })
                                            }
                                            {move || (edit_type.get() == "YT_RTMP" && edit_suggest_none.get()).then(|| view! {
                                                <div class="oauth-suggest-hint" data-testid="oauth-suggest-hint">
                                                    "No grant owns this stream key \u{2014} authorize the channel that does via \"Authorize new channel\"."
                                                </div>
                                            })}
                                            <div class="edit-row checkboxes">
                                                <label class="checkbox-label">
                                                    <input data-testid="endpoint-edit-enabled"
                                                        type="checkbox"
                                                        prop:checked=move || edit_enabled.get()
                                                        on:change=move |ev| set_edit_enabled.set(event_target_checked(&ev))
                                                    />
                                                    "Enabled"
                                                </label>
                                                <label class="checkbox-label">
                                                    <input data-testid="endpoint-edit-fast"
                                                        type="checkbox"
                                                        prop:checked=move || edit_fast.get()
                                                        on:change=move |ev| set_edit_fast.set(event_target_checked(&ev))
                                                    />
                                                    "Fast Mode"
                                                </label>
                                            </div>
                                            <div class="edit-actions">
                                                <button data-testid="endpoint-edit-save"
                                                    class="save"
                                                    on:click=save_edit
                                                    disabled=move || saving.get()
                                                >
                                                    {move || if saving.get() { "Saving..." } else { "Save" }}
                                                </button>
                                                <button data-testid="endpoint-edit-cancel" on:click=cancel_edit disabled=move || saving.get()>"Cancel"</button>
                                            </div>
                                        </div>
                                    }.into_any()
                                } else {
                                    let ep_clone = ep_for_edit.clone();
                                    view! {
                                        <>
                                            <div class="endpoint-header">
                                                <strong>{alias.clone()}</strong>
                                                <span class="service-type">{service_type.clone()}</span>
                                                {move || key_settings.get().into_iter().find(|k| k.endpoint_id == id).map(|k| view! {
                                                    <span class="youtube-key-setting" data-testid="youtube-key-setting" data-verdict=k.verdict.clone()>
                                                        {k.label()}
                                                    </span>
                                                })}
                                                <span class=move || if enabled { "badge active" } else { "badge" }>
                                                    {if enabled { "Enabled" } else { "Disabled" }}
                                                </span>
                                                {if is_fast { Some(view! { <span class="badge fast">"Fast"</span> }) } else { None }}
                                            </div>
                                            <div class="endpoint-actions">
                                                <button data-testid="endpoint-edit" on:click=move |_| start_edit(&ep_clone)>"Edit"</button>
                                                <button data-testid="endpoint-delete" class="danger" on:click=move |_| {
                                                    leptos::task::spawn_local(async move {
                                                        let _ = api::delete_endpoint(id).await;
                                                        if let Ok(eps) = api::list_endpoints().await {
                                                            store.endpoints_list.set(eps);
                                                        }
                                                    });
                                                }>"Delete"</button>
                                            </div>
                                        </>
                                    }.into_any()
                                }
                            }}
                        </div>
                    }
                }).collect_view()}
            </div>
        </div>
    }
}
