//! Test-only submodule roll-up for `endpoint_task`. Keeps a single
//! `#[cfg(test)]` declaration at the end of `endpoint_task.rs` (file-size
//! gate) while still splitting tests across focused files.

#[path = "endpoint_task_backoff_tests.rs"]
mod backoff_tests;
#[path = "endpoint_task_custom_rtmp_tests.rs"]
mod custom_rtmp_tests;
#[path = "disk_cache_prefetch_tests.rs"]
mod disk_cache_prefetch_tests;
#[path = "disk_cache_stall_tests.rs"]
mod disk_cache_stall_tests;
#[path = "fast_self_healing_tests.rs"]
mod fast_self_healing_tests;
#[path = "endpoint_task_flv_tests.rs"]
mod flv_tests;
#[path = "keepalive_freeze_tests.rs"]
mod keepalive_freeze_tests;
#[path = "endpoint_task_reconnect_tests.rs"]
mod reconnect_tests;
#[path = "refill_tests.rs"]
mod refill_tests;
#[path = "rescue_behavioral_tests.rs"]
mod rescue_behavioral_tests;
#[path = "rescue_endpoint_loop_tests.rs"]
mod rescue_endpoint_loop_tests;
#[path = "endpoint_task_rescue_tests.rs"]
mod rescue_tests;
#[path = "endpoint_task_resend_tests.rs"]
mod resend_tests;
#[path = "endpoint_task_rust_push_tests.rs"]
mod rust_push_tests;
#[path = "endpoint_task_service_type_tests.rs"]
mod service_type_tests;
#[path = "source_end_loop_tests.rs"]
mod source_end_loop_tests;
#[path = "endpoint_task_tests.rs"]
mod tests;
