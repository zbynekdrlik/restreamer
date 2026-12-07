//! Unit tests for `parse_pusher_kind` in `db/v2.rs`.
//! Kills the surviving mutants:
//! - "delete match arm 'rust'" -> Rust variant would map to default (Ffmpeg)
//! - "replace -> Default::default()" -> all variants would return Ffmpeg
//!
//! `parse_pusher_kind` is private, so we test it indirectly via
//! `list_endpoint_configs` which calls it on every row.

use super::*;
use crate::models::PusherKind;

async fn setup() -> sqlx::sqlite::SqlitePool {
    let pool = create_memory_pool().await.unwrap();
    run_migrations(&pool).await.unwrap();
    pool
}

/// Inserting an endpoint with pusher="rust" and reading it back must yield
/// `PusherKind::Rust`, not `PusherKind::Ffmpeg`.
/// Kills the "delete match arm 'rust'" mutant.
#[tokio::test]
async fn parse_pusher_kind_rust_roundtrip() {
    let pool = setup().await;
    let id = create_endpoint_config(&pool, "yt-rust", "YT_RTMP", "key1", false)
        .await
        .unwrap();
    // `create_endpoint_config` now defaults to "rust" explicitly (post-#196);
    // the redundant UPDATE makes the intent obvious and exercises the
    // round-trip path for the literal "rust" parser arm.
    sqlx::query("UPDATE endpoint_configs SET pusher = 'rust' WHERE id = ?1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();

    let configs = list_endpoint_configs(&pool).await.unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(
        configs[0].pusher,
        PusherKind::Rust,
        "pusher='rust' in DB must deserialize to PusherKind::Rust; \
         kills 'delete match arm rust' and 'replace -> Default::default()' mutants"
    );
}

/// Inserting an endpoint with pusher="ffmpeg" must yield `PusherKind::Ffmpeg`.
#[tokio::test]
async fn parse_pusher_kind_ffmpeg_roundtrip() {
    let pool = setup().await;
    let id = create_endpoint_config(&pool, "fb-ffmpeg", "FB", "key2", false)
        .await
        .unwrap();
    sqlx::query("UPDATE endpoint_configs SET pusher = 'ffmpeg' WHERE id = ?1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();

    let configs = list_endpoint_configs(&pool).await.unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].pusher, PusherKind::Ffmpeg);
}

/// An unknown pusher value must fall back to `PusherKind::default()` —
/// post-#196 the default is `Rust`. The wildcard arm in
/// `parse_pusher_kind` exists for read-back resilience: if a future
/// binary writes a new variant name we don't recognise here, we should
/// still surface the working backend rather than the broken legacy one.
#[tokio::test]
async fn parse_pusher_kind_unknown_defaults_to_rust() {
    let pool = setup().await;
    let id = create_endpoint_config(&pool, "vimeo-unk", "VIMEO", "key3", false)
        .await
        .unwrap();
    sqlx::query("UPDATE endpoint_configs SET pusher = 'unknown_backend' WHERE id = ?1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();

    let configs = list_endpoint_configs(&pool).await.unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(
        configs[0].pusher,
        PusherKind::Rust,
        "unknown pusher string must fall back to PusherKind::default() — \
         post-#196 default is Rust (was Ffmpeg before v0.17.0)"
    );
}

/// `list_endpoint_configs` on an empty table must return an empty Vec, not an
/// error. Kills the "replace -> Ok(vec![])" mutant indirectly: when rows exist
/// (covered by the tests above) the function must NOT return empty.
#[tokio::test]
async fn list_endpoint_configs_empty_table_returns_empty_vec() {
    let pool = setup().await;
    let configs = list_endpoint_configs(&pool).await.unwrap();
    assert!(
        configs.is_empty(),
        "empty table must return empty vec, not an error"
    );
}

/// Verify that two endpoints inserted with different pusher kinds are both
/// returned by `list_endpoint_configs` with the correct kinds, in id order.
/// This exercises the full row-mapping path and makes the "replace ->
/// Ok(vec![])" mutant fail because the returned vec has a non-zero length.
#[tokio::test]
async fn list_endpoint_configs_returns_all_rows_with_correct_pusher() {
    let pool = setup().await;
    let id1 = create_endpoint_config(&pool, "ep-rust", "YT_RTMP", "r-key", false)
        .await
        .unwrap();
    let id2 = create_endpoint_config(&pool, "ep-ffmpeg", "FB", "f-key", false)
        .await
        .unwrap();

    sqlx::query("UPDATE endpoint_configs SET pusher = 'rust' WHERE id = ?1")
        .bind(id1)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE endpoint_configs SET pusher = 'ffmpeg' WHERE id = ?1")
        .bind(id2)
        .execute(&pool)
        .await
        .unwrap();

    let configs = list_endpoint_configs(&pool).await.unwrap();
    assert_eq!(
        configs.len(),
        2,
        "list_endpoint_configs must return all rows; \
         kills 'replace -> Ok(vec![])' mutant"
    );
    assert_eq!(configs[0].pusher, PusherKind::Rust);
    assert_eq!(configs[1].pusher, PusherKind::Ffmpeg);
}

/// #444: the custom RTMP server URL is written by the create and update
/// queries and read back by every endpoint read (list, get, event, template).
#[tokio::test]
async fn the_custom_rtmp_url_round_trips_through_create_update_and_every_read() {
    let pool = setup().await;
    let first = create_endpoint_config(&pool, "yt", "YT_RTMP", "k0", false)
        .await
        .unwrap();
    let id = create_endpoint_config_with_url(
        &pool,
        "castr",
        "CUSTOM_RTMP",
        "k1",
        true,
        "rtmp://fr.castr.io/static",
    )
    .await
    .unwrap();
    assert_eq!(id, first + 1, "the new row's id is returned");

    let ep = get_endpoint_config(&pool, id).await.unwrap().unwrap();
    assert_eq!(ep.rtmp_url, "rtmp://fr.castr.io/static");
    assert_eq!(ep.service_type, "CUSTOM_RTMP");
    assert!(ep.is_fast);

    update_endpoint_config_with_url(
        &pool,
        id,
        "castr 2",
        "CUSTOM_RTMP",
        "k2",
        false,
        false,
        "rtmps://de.castr.io:443/static",
    )
    .await
    .unwrap();
    let got = get_endpoint_config(&pool, id).await.unwrap().unwrap();
    assert_eq!(
        (got.alias.as_str(), got.stream_key.as_str(), got.enabled),
        ("castr 2", "k2", false)
    );

    // get_event_endpoints / get_template_endpoints list enabled rows only.
    sqlx::query("UPDATE endpoint_configs SET enabled = 1 WHERE id = ?1")
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    let event = create_streaming_event(&pool, "sunday").await.unwrap();
    attach_endpoint_to_event(&pool, event, id).await.unwrap();
    let template = create_template(&pool, "tpl", None, None).await.unwrap();
    attach_endpoint_to_template(&pool, template, id)
        .await
        .unwrap();

    let listed = list_endpoint_configs(&pool).await.unwrap();
    let by_event = get_event_endpoints(&pool, event).await.unwrap();
    let by_template = get_template_endpoints(&pool, template).await.unwrap();
    for (what, url) in [
        ("list", listed[1].rtmp_url.clone()),
        ("get", got.rtmp_url.clone()),
        ("event", by_event[0].rtmp_url.clone()),
        ("template", by_template[0].rtmp_url.clone()),
    ] {
        assert_eq!(url, "rtmps://de.castr.io:443/static", "{what}");
    }
    assert_eq!(listed[0].rtmp_url, "", "a fixed-service row has no URL");
}

/// #446: the status claim writes only while the row is still in `from`, and
/// reports who won.
#[tokio::test]
async fn claim_delivery_instance_status_is_compare_and_set() {
    let pool = setup().await;
    let id = create_delivery_instance(
        &pool,
        1,
        "rs-delivery-evt1",
        "127.0.0.1",
        "cpx22",
        None,
        "t",
    )
    .await
    .unwrap();
    update_delivery_instance_status(&pool, id, "failed")
        .await
        .unwrap();
    assert!(
        !claim_delivery_instance_status(&pool, id, "delivering", "deleted")
            .await
            .unwrap(),
        "a claim from the wrong status must lose"
    );
    assert_eq!(
        get_delivery_instance(&pool, id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert!(
        claim_delivery_instance_status(&pool, id, "failed", "deleted")
            .await
            .unwrap()
    );
    assert_eq!(
        get_delivery_instance(&pool, id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "deleted"
    );
    assert!(
        !claim_delivery_instance_status(&pool, id, "failed", "delivering")
            .await
            .unwrap(),
        "a second claim of the same row must lose"
    );
}

/// #446 fourth review: the stop mark overwrites any status but `deleted`.
#[tokio::test]
async fn mark_delivery_instance_stopping_skips_only_a_deleted_row() {
    let pool = setup().await;
    let id = create_delivery_instance(
        &pool,
        1,
        "rs-delivery-evt1",
        "127.0.0.1",
        "cpx22",
        None,
        "t",
    )
    .await
    .unwrap();
    for from in [
        "creating",
        "booting",
        "initializing",
        "delivering",
        "failed",
        "stopping",
    ] {
        update_delivery_instance_status(&pool, id, from)
            .await
            .unwrap();
        assert!(
            mark_delivery_instance_stopping(&pool, id).await.unwrap(),
            "{from}: not marked"
        );
        assert_eq!(
            get_delivery_instance(&pool, id)
                .await
                .unwrap()
                .unwrap()
                .status,
            "stopping"
        );
    }
    update_delivery_instance_status(&pool, id, "deleted")
        .await
        .unwrap();
    assert!(!mark_delivery_instance_stopping(&pool, id).await.unwrap());
    assert_eq!(
        get_delivery_instance(&pool, id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "deleted"
    );
}
