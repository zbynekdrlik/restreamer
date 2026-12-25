//! #368/#470: the one pusher factory, and the #437 gap rule of the live chunks.

use super::*;
use crate::endpoint_stats::EndpointStats;
use std::sync::Arc;

fn target(service_type: ServiceType) -> PushTarget {
    PushTarget {
        alias: "ep".to_string(),
        service_type,
        stream_key: "key-1".to_string(),
    }
}

fn stats_with(fault_hook: Option<FaultHook>) -> Stats {
    Arc::new(tokio::sync::Mutex::new(EndpointStats {
        fault_hook,
        ..Default::default()
    }))
}

/// Every live, rescue and warmup pusher must come from
/// `build_endpoint_pusher`, or that path streams without the endpoint's fault
/// hook, and a second connection to one output can slip in. No other
/// production file may construct a `RtmpPusher` itself.
#[test]
fn every_rust_pusher_is_built_by_the_one_factory() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut builders = Vec::new();
    for entry in std::fs::read_dir(&src).expect("read src") {
        let path = entry.expect("dir entry").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
            continue;
        }
        let text = std::fs::read_to_string(&path).expect("read source");
        let production = text.split("#[cfg(test)]").next().unwrap_or_default();
        for _ in production.matches("RtmpPusher::new(") {
            builders.push(name.to_string());
        }
    }
    assert_eq!(
        builders,
        ["pushable.rs"],
        "build the pusher with pushable::build_endpoint_pusher"
    );
}

/// #469: the factory takes the hook from the endpoint stats, so every pusher
/// the endpoint builds (live, rescue, warmup) is severable, and no pusher of
/// an endpoint without one is.
#[tokio::test]
async fn the_built_pusher_uses_the_hook_in_the_endpoint_stats() {
    let hook = FaultHook::default();
    for svc in [ServiceType::YtRtmp, ServiceType::Facebook] {
        let armed = build_endpoint_pusher(&target(svc), &stats_with(Some(hook.clone()))).await;
        assert!(
            armed.fault_hook().is_some_and(|h| h.same_hook(&hook)),
            "{svc:?}"
        );
        let plain = build_endpoint_pusher(&target(svc), &stats_with(None)).await;
        assert!(
            plain.fault_hook().is_none(),
            "{svc:?}: no CI event, no hook"
        );
    }
}

#[test]
fn the_push_target_is_read_from_the_endpoint_config() {
    let ep: crate::api::EndpointConfig = serde_json::from_value(serde_json::json!({
        "alias": "YT NLW 4k", "service_type": "YT_RTMP", "stream_key": "key-9"
    }))
    .expect("a VPS endpoint entry");
    let t = PushTarget::for_endpoint(&ep, ServiceType::YtRtmp);
    assert_eq!(t.alias, "YT NLW 4k");
    assert_eq!(t.stream_key, "key-9");
    assert_eq!(t.service_type, ServiceType::YtRtmp);
}

#[test]
fn only_a_live_id_that_does_not_follow_the_last_one_is_a_gap() {
    let mut c = ChunkContinuity::default();
    assert!(!c.is_gap(10), "the first live chunk has nothing to follow");
    assert!(!c.is_gap(11));
    assert!(!c.is_gap(12));
    assert!(c.is_gap(14), "12 -> 14 skips a chunk");
    assert!(c.is_gap(14), "a repeated id is no continuation");
    assert!(c.is_gap(3), "a backward id is a gap");
    assert!(!c.is_gap(4));
}
