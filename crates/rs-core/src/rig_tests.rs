use super::*;

fn configured() -> RigMachine {
    RigMachine {
        name: "stream-snv".into(),
        addresses: vec!["10.77.9.204".into(), "10.77.7.116".into()],
    }
}

#[test]
fn state_round_trips_and_rejects_other_words() {
    assert_eq!(RigState::parse("on"), Some(RigState::On));
    assert_eq!(RigState::parse("off"), Some(RigState::Off));
    assert_eq!(RigState::parse("OFF"), None);
    assert_eq!(RigState::parse(""), None);
    assert_eq!(RigState::On.as_str(), "on");
    assert_eq!(RigState::Off.as_str(), "off");
    assert_eq!(serde_json::to_value(RigState::Off).unwrap(), "off");
}

#[test]
fn the_identity_file_wins_over_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("machine.json");
    std::fs::write(
        &file,
        r#"{"name":"mediabox-besiedka-snv","venue":"snv","addresses":["10.77.9.50"]}"#,
    )
    .unwrap();
    let got = resolve_machine(&file, Some(&configured()));
    assert_eq!(
        got.machine,
        Some(RigMachine {
            name: "mediabox-besiedka-snv".into(),
            addresses: vec!["10.77.9.50".into()],
        })
    );
    assert_eq!(got.problem, None);
}

#[test]
fn no_file_falls_back_to_the_config() {
    let dir = tempfile::tempdir().unwrap();
    let got = resolve_machine(&dir.path().join("missing.json"), Some(&configured()));
    assert_eq!(got.machine, Some(configured()));
    assert_eq!(got.problem, None);
}

#[test]
fn neither_source_leaves_the_machine_out() {
    let dir = tempfile::tempdir().unwrap();
    let got = resolve_machine(&dir.path().join("missing.json"), None);
    assert_eq!(got.machine, None);
    assert_eq!(got.problem, None);
}

#[test]
fn an_invalid_file_falls_back_and_reports_a_problem() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("machine.json");
    std::fs::write(&file, b"{not json").unwrap();
    let got = resolve_machine(&file, Some(&configured()));
    assert_eq!(got.machine, Some(configured()));
    assert!(got.problem.unwrap().contains("is not valid"));

    std::fs::write(&file, br#"{"name":"  ","addresses":[]}"#).unwrap();
    let got = resolve_machine(&file, None);
    assert_eq!(got.machine, None);
    assert!(got.problem.unwrap().contains("empty name"));
}

#[test]
fn an_unreadable_path_falls_back_and_reports_a_problem() {
    // A directory where the file should be: exists, but cannot be read.
    let dir = tempfile::tempdir().unwrap();
    let got = resolve_machine(dir.path(), Some(&configured()));
    assert_eq!(got.machine, Some(configured()));
    assert!(got.problem.unwrap().contains("unreadable"));
}

#[test]
fn switching_publishes_the_state_to_followers() {
    let switch = RigSwitch::new(RigState::On);
    let rx = switch.subscribe();
    assert_eq!(switch.begin_off().unwrap().commit(), RigState::On);
    assert_eq!(*rx.borrow(), RigState::Off);
    assert!(!switch.is_on());
    assert_eq!(switch.switch_on(), RigState::Off);
    assert_eq!(*rx.borrow(), RigState::On);
    assert!(switch.is_on());
    assert_eq!(switch.state(), RigState::On);
    assert_eq!(RigSwitch::new(RigState::Off).state(), RigState::Off);
}

#[test]
fn a_delivery_start_is_refused_while_off() {
    let switch = Arc::new(RigSwitch::new(RigState::Off));
    assert_eq!(switch.begin_delivery_start().unwrap_err(), ServiceOff);
    // The text callers log and answer with names the way back on.
    assert_eq!(
        ServiceOff.to_string(),
        "the service is switched off (PUT /api/state on)"
    );
    assert_eq!(switch.starts_in_flight(), 0);
}

#[test]
fn off_is_refused_while_a_start_runs_and_allowed_after_it() {
    let switch = Arc::new(RigSwitch::new(RigState::On));
    let guard = switch.begin_delivery_start().unwrap();
    let second = switch.begin_delivery_start().unwrap();
    assert_eq!(switch.starts_in_flight(), 2);
    assert_eq!(
        switch.begin_off().unwrap_err(),
        OffRefused::DeliveryStarting
    );
    assert!(switch.is_on(), "a refused off changes nothing");
    drop(guard);
    assert_eq!(
        switch.begin_off().unwrap_err(),
        OffRefused::DeliveryStarting
    );
    drop(second);
    assert_eq!(switch.starts_in_flight(), 0);
    assert_eq!(switch.begin_off().unwrap().commit(), RigState::On);
}

#[test]
fn a_pending_off_refuses_starts_but_publishes_nothing_until_committed() {
    let switch = Arc::new(RigSwitch::new(RigState::On));
    let rx = switch.subscribe();
    let pending = switch.begin_off().unwrap();
    assert_eq!(switch.begin_delivery_start().unwrap_err(), ServiceOff);
    assert!(switch.is_on());
    assert_eq!(
        *rx.borrow(),
        RigState::On,
        "followers never see an uncommitted off"
    );
    drop(pending);
    assert!(switch.is_on());
    let guard = switch
        .begin_delivery_start()
        .expect("an abandoned off allows starts again");
    drop(guard);
    let pending = switch.begin_off().unwrap();
    assert_eq!(pending.commit(), RigState::On);
    assert_eq!(*rx.borrow(), RigState::Off);
    assert_eq!(switch.begin_delivery_start().unwrap_err(), ServiceOff);
    // Back on: the pending flag was cleared by the commit.
    switch.switch_on();
    assert!(switch.begin_delivery_start().is_ok());
}

#[tokio::test]
async fn one_change_at_a_time() {
    let switch = RigSwitch::new(RigState::On);
    let held = switch.try_begin_change().expect("first change");
    assert!(switch.try_begin_change().is_none(), "second change = 409");
    drop(held);
    assert!(switch.try_begin_change().is_some());
}

#[tokio::test]
async fn waiting_for_the_ingest_report() {
    let switch = Arc::new(RigSwitch::new(RigState::On));
    // No ingest loop in this process: nothing to wait for.
    assert_eq!(switch.ingest_listening(), None);
    assert!(switch.wait_ingest(false, Duration::from_millis(10)).await);

    switch.report_ingest_listening(true);
    assert_eq!(switch.ingest_listening(), Some(true));
    assert!(!switch.wait_ingest(false, Duration::from_millis(50)).await);
    assert!(switch.wait_ingest(true, Duration::from_millis(10)).await);

    let reporter = Arc::clone(&switch);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        reporter.report_ingest_listening(false);
    });
    assert!(switch.wait_ingest(false, Duration::from_secs(5)).await);
}

#[tokio::test]
async fn wait_for_state_follows_the_switch() {
    let switch = Arc::new(RigSwitch::new(RigState::Off));
    let mut rx = switch.subscribe();
    let s = Arc::clone(&switch);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        s.switch_on();
    });
    assert!(wait_for_state(&mut rx, RigState::On).await);
    drop(switch);
}

#[test]
fn rig_config_reads_the_contract_shape() {
    let cfg: RigConfig = serde_json::from_str(
        r#"{"machine":{"name":"stream-pp","addresses":["10.77.8.204","10.77.7.100"]}}"#,
    )
    .unwrap();
    assert_eq!(cfg.machine.unwrap().addresses.len(), 2);
    let empty: RigConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(empty.machine, None);
}

#[tokio::test]
async fn switched_off_resolves_on_off_only() {
    let (tx, mut rig) = watch::channel(RigState::On);
    let mut rx2 = rig.clone();
    let waiter = tokio::spawn(async move { switched_off(&mut rx2).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    tx.send_replace(RigState::Off);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    // Already off: at once.
    tokio::time::timeout(Duration::from_secs(5), switched_off(&mut rig))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_gone_switch_never_reads_as_off() {
    let (tx, mut rig) = watch::channel(RigState::On);
    drop(tx);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), switched_off(&mut rig))
            .await
            .is_err()
    );
}
