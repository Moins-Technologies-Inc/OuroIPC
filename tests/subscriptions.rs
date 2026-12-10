//! Coalescing subscriptions, reconnect match re-registration, idle probe, and match-rule quota
//! tests (CORE-007 acceptances 5, 6, 7, 9, 18; R10, R11).

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ouro_ipc::{Bus, BusKind, Event, IpcConfig, IpcError, Match, SubOpts, Target};
use ouro_test::dbus::{MockScript, TestBus};
use zbus::OwnedVariant;

const SVC_NAME: &str = "tech.moins.Test.SubSvc";
const SVC_PATH: &str = "/tech/moins/Test/SubObj";
const SVC_IFACE: &str = "tech.moins.Test.SubIface";
const PROPS_IFACE: &str = "org.freedesktop.DBus.Properties";
const OBJ_MGR_IFACE: &str = "org.freedesktop.DBus.ObjectManager";

fn emit_props_changed(
    conn: &zbus::Connection,
    path: &str,
    iface: &str,
    changed: HashMap<&str, zbus::Variant<'_>>,
    invalidated: Vec<&str>,
) {
    let conn = conn.clone();
    let path = path.to_owned();
    let iface = iface.to_owned();
    let changed_owned: HashMap<String, OwnedVariant> = changed
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.try_to_owned().expect("owned")))
        .collect();
    let invalidated_owned: Vec<String> = invalidated.into_iter().map(str::to_owned).collect();
    ouro_test::exec()
        .run(
            async move {
                let msg =
                    zbus::message::Message::signal(path.as_str(), PROPS_IFACE, "PropertiesChanged")
                        .build(&(iface.as_str(), changed_owned, invalidated_owned))
                        .expect("signal body");
                conn.send(&msg).await.expect("send PropertiesChanged");
            },
            Duration::from_secs(5),
        )
        .expect("emit_props_changed");
}

#[test]
fn watch_props_delivers_changes_and_invalidations() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter conn");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let target = Target {
        dest: SVC_NAME,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "sub",
    };
    let sub = bus.watch_props(&target).expect("watch_props");

    let mut changed = HashMap::new();
    changed.insert("Level", zbus::Variant::from(73u32));
    emit_props_changed(&emitter, SVC_PATH, SVC_IFACE, changed, vec!["Stale"]);

    let mut seen_level = None;
    let mut seen_stale = false;
    for _ in 0..2 {
        let ev = sub
            .recv_timeout(Duration::from_secs(2))
            .expect("recv")
            .expect("expected event");
        match ev {
            Event::Prop { prop, value, .. } if prop.as_ref() == "Level" => {
                seen_level = Some(u32::try_from(value.expect("Some")).expect("u32"));
            }
            Event::Prop { prop, value, .. } if prop.as_ref() == "Stale" => {
                assert!(value.is_none(), "invalidated property must have None value");
                seen_stale = true;
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert_eq!(seen_level, Some(73));
    assert!(seen_stale);
}

#[test]
fn watch_props_no_activation_on_absent_service() {
    let tb = TestBus::session_like()
        .expect("TestBus")
        .with_activatable("tech.moins.Test.AbsentWatch")
        .expect("with_activatable");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");
    let target = Target {
        dest: "tech.moins.Test.AbsentWatch",
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "absent",
    };
    let err = bus.watch_props(&target).expect_err("absent must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { .. }),
        "got {err:?}"
    );
    tb.assert_no_activation().expect("no activation");
}

#[test]
fn watch_props_idle_probe_30s_zero_wakeups() {
    if std::env::var("OURO_IPC_TEST_WATCH_IDLE").is_ok() {
        let addr = std::env::var("OURO_IPC_TEST_BUS_ADDR").expect("addr");
        let bus = Bus::connect(
            ouro_test::exec(),
            BusKind::Address(addr),
            &IpcConfig::default(),
        )
        .expect("connect");
        let target = Target {
            dest: SVC_NAME,
            path: SVC_PATH,
            iface: SVC_IFACE,
            what: "idle",
        };
        let sub = bus.watch_props(&target).expect("watch_props");
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "READY").expect("ready");
        stdout.flush().expect("flush");
        // Block indefinitely in zero-wakeup Subscription::recv() while parent probes for 30s.
        let _ = sub.recv();
        return;
    }

    let tb = TestBus::session_like().expect("TestBus");
    let _mock = tb
        .spawn_mock(SVC_NAME, MockScript::new())
        .expect("spawn mock");

    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(&exe)
        .args([
            "--exact",
            "watch_props_idle_probe_30s_zero_wakeups",
            "--nocapture",
        ])
        .env("OURO_IPC_TEST_WATCH_IDLE", "1")
        .env("OURO_IPC_TEST_BUS_ADDR", &tb.address)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn idle child");

    let stdout = child.stdout.take().expect("child stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let mut ready = false;
    while reader.read_line(&mut line).expect("read line") > 0 {
        if line.trim() == "READY" {
            ready = true;
            break;
        }
        line.clear();
    }
    assert!(ready, "idle subscriber child did not report READY");

    let report = ouro_test::idle::idle_probe_with_options(
        child.id(),
        Duration::from_secs(30),
        &ouro_test::idle::DriverAllowList::default(),
        ouro_test::idle::IdleProbeOptions {
            settle: Duration::from_millis(500),
            window_restarts: 1,
        },
    )
    .expect("idle_probe_with_options");

    let _ = child.kill();
    let _ = child.wait();

    assert_eq!(
        report.gated_per_s, 0.0,
        "idle watch_props subscriber must cause zero wakeups over 30s, got: {report:?}"
    );
}

#[test]
fn reconnect_reestablishes_matches_and_delivers_reconnected() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![30, 60, 120]);
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let target = Target {
        dest: SVC_NAME,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "sub",
    };
    let sub = bus.watch_props(&target).expect("watch_props");
    let old_unique = bus.unique_name().expect("old unique");

    // Drop the client connection to simulate a bus restart/disconnect.
    tb.drop_connection(&old_unique).expect("drop_connection");
    std::thread::sleep(Duration::from_millis(50));

    // Next call reconnects and re-establishes active matches.
    let start = Instant::now();
    assert!(bus.name_has_owner(SVC_NAME).expect("reconnect call"));
    assert!(start.elapsed() < Duration::from_millis(2_600));
    assert_ne!(bus.unique_name().as_deref(), Some(old_unique.as_str()));

    // Subscription must receive Reconnected.
    let ev = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv Reconnected")
        .expect("expected Reconnected");
    assert!(
        matches!(ev, Event::Reconnected),
        "expected Event::Reconnected, got {ev:?}"
    );

    // Emit a new PropertiesChanged after reconnect and verify it arrives.
    let mut changed = HashMap::new();
    changed.insert("AfterReconnect", zbus::Variant::from(999u32));
    emit_props_changed(&emitter, SVC_PATH, SVC_IFACE, changed, vec![]);

    let ev2 = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv after reconnect")
        .expect("expected Prop");
    match ev2 {
        Event::Prop { prop, value, .. } => {
            assert_eq!(prop.as_ref(), "AfterReconnect");
            assert_eq!(u32::try_from(value.expect("val")).expect("u32"), 999);
        }
        other => panic!("expected Prop after reconnect, got {other:?}"),
    }
}

#[test]
fn coalescing_10k_properties_changed_no_resync_exact_final_state() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let mut cfg = IpcConfig::default();
    cfg.set_subscription_queue(256);
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let target = Target {
        dest: SVC_NAME,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "burst",
    };
    let sub = bus.watch_props(&target).expect("watch_props");

    // Emit 10,000 PropertiesChanged signals across 16 distinct properties (<= 256) while receiver is stalled.
    let emitter_clone = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                let mut expected: HashMap<String, u32> = HashMap::new();
                for i in 0u32..10_000 {
                    let key = format!("Prop{}", i % 16);
                    expected.insert(key.clone(), i);
                    let mut changed: HashMap<String, OwnedVariant> = HashMap::with_capacity(1);
                    changed.insert(key, zbus::Variant::from(i).try_to_owned().expect("v"));
                    let msg =
                        zbus::message::Message::signal(SVC_PATH, PROPS_IFACE, "PropertiesChanged")
                            .build(&(SVC_IFACE, changed, Vec::<String>::new()))
                            .expect("body");
                    emitter_clone.send(&msg).await.expect("send");
                }
                // Sentinel property so receiver knows the entire 10k burst was delivered.
                let mut done_map: HashMap<String, OwnedVariant> = HashMap::with_capacity(1);
                done_map.insert(
                    "BurstDone".to_owned(),
                    zbus::Variant::from(1u32).try_to_owned().expect("v"),
                );
                let msg =
                    zbus::message::Message::signal(SVC_PATH, PROPS_IFACE, "PropertiesChanged")
                        .build(&(SVC_IFACE, done_map, Vec::<String>::new()))
                        .expect("body");
                emitter_clone.send(&msg).await.expect("send sentinel");
                expected
            },
            Duration::from_secs(30),
        )
        .expect("emit 10k burst");

    let mut observed: HashMap<String, u32> = HashMap::new();
    let mut saw_done = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !saw_done && Instant::now() < deadline {
        if let Some(ev) = sub.recv_timeout(Duration::from_millis(500)).expect("recv") {
            match ev {
                Event::Resync { dropped } => {
                    panic!("unexpected Resync({dropped}) during <=256-key PropertiesChanged burst");
                }
                Event::Prop { prop, value, .. } => {
                    let v = u32::try_from(value.expect("some")).expect("u32");
                    if prop.as_ref() == "BurstDone" {
                        saw_done = true;
                    } else {
                        observed.insert(prop.to_string(), v);
                    }
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
    }
    assert!(saw_done, "did not receive BurstDone sentinel");
    assert_eq!(observed.len(), 16);
    for slot in 0u32..16 {
        let last = ((9_999 - slot) / 16) * 16 + slot;
        assert_eq!(
            observed.get(&format!("Prop{slot}")),
            Some(&last),
            "mismatch for Prop{slot}"
        );
    }
}

#[test]
fn interleaved_interfaces_added_removed_epoch_order() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let rule = Match::signal().sender(SVC_NAME);
    let sub = bus.subscribe(rule, SubOpts::default()).expect("subscribe");

    let emitter_clone = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                // Epoch 0: A=1 then A=2 (must coalesce to A=2)
                for v in [1u32, 2u32] {
                    let mut m: HashMap<String, OwnedVariant> = HashMap::new();
                    m.insert(
                        "A".to_owned(),
                        zbus::Variant::from(v).try_to_owned().expect("v"),
                    );
                    let msg =
                        zbus::message::Message::signal(SVC_PATH, PROPS_IFACE, "PropertiesChanged")
                            .build(&(SVC_IFACE, m, Vec::<String>::new()))
                            .expect("body");
                    emitter_clone.send(&msg).await.expect("send");
                }
                // Plain signal: InterfacesAdded (advances epoch to 1)
                let added =
                    zbus::message::Message::signal(SVC_PATH, OBJ_MGR_IFACE, "InterfacesAdded")
                        .build(&("/tech/moins/Test/Child", vec![SVC_IFACE]))
                        .expect("body");
                emitter_clone.send(&added).await.expect("send added");

                // Epoch 1: A=3 then A=4 (must coalesce to A=4, AFTER InterfacesAdded)
                for v in [3u32, 4u32] {
                    let mut m: HashMap<String, OwnedVariant> = HashMap::new();
                    m.insert(
                        "A".to_owned(),
                        zbus::Variant::from(v).try_to_owned().expect("v"),
                    );
                    let msg =
                        zbus::message::Message::signal(SVC_PATH, PROPS_IFACE, "PropertiesChanged")
                            .build(&(SVC_IFACE, m, Vec::<String>::new()))
                            .expect("body");
                    emitter_clone.send(&msg).await.expect("send");
                }
                // Plain signal: InterfacesRemoved (advances epoch to 2)
                let removed =
                    zbus::message::Message::signal(SVC_PATH, OBJ_MGR_IFACE, "InterfacesRemoved")
                        .build(&("/tech/moins/Test/Child", vec![SVC_IFACE]))
                        .expect("body");
                emitter_clone.send(&removed).await.expect("send removed");
            },
            Duration::from_secs(5),
        )
        .expect("emit sequence");

    std::thread::sleep(Duration::from_millis(100));

    let events: Vec<Event> = sub.try_iter().collect();
    assert_eq!(
        events.len(),
        4,
        "expected 4 coalesced events, got {events:?}"
    );
    match &events[0] {
        Event::Prop { prop, value, .. } => {
            assert_eq!(prop.as_ref(), "A");
            assert_eq!(
                u32::try_from(value.as_ref().expect("v").try_clone().expect("c")).expect("u32"),
                2
            );
        }
        other => panic!("event 0 expected Prop(A=2), got {other:?}"),
    }
    match &events[1] {
        Event::Signal(msg) => {
            assert_eq!(
                msg.header().member().map(|m| m.as_str()),
                Some("InterfacesAdded")
            );
        }
        other => panic!("event 1 expected InterfacesAdded, got {other:?}"),
    }
    match &events[2] {
        Event::Prop { prop, value, .. } => {
            assert_eq!(prop.as_ref(), "A");
            assert_eq!(
                u32::try_from(value.as_ref().expect("v").try_clone().expect("c")).expect("u32"),
                4
            );
        }
        other => panic!("event 2 expected Prop(A=4), got {other:?}"),
    }
    match &events[3] {
        Event::Signal(msg) => {
            assert_eq!(
                msg.header().member().map(|m| m.as_str()),
                Some("InterfacesRemoved")
            );
        }
        other => panic!("event 3 expected InterfacesRemoved, got {other:?}"),
    }
}

#[test]
fn plain_signal_10k_flood_stalled_receiver_yields_resync() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let mut cfg = IpcConfig::default();
    cfg.set_subscription_queue(256);
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let rule = Match::signal().sender(SVC_NAME).interface(OBJ_MGR_IFACE);
    let sub = bus.subscribe(rule, SubOpts::default()).expect("subscribe");

    let emitter_clone = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                for i in 0u32..9_999 {
                    let msg = zbus::message::Message::signal(SVC_PATH, OBJ_MGR_IFACE, "Ping")
                        .build(&(i,))
                        .expect("body");
                    emitter_clone.send(&msg).await.expect("send ping");
                }
                let removed =
                    zbus::message::Message::signal(SVC_PATH, OBJ_MGR_IFACE, "InterfacesRemoved")
                        .build(&("/tech/moins/Test/Gone", vec![SVC_IFACE]))
                        .expect("body");
                emitter_clone.send(&removed).await.expect("send removed");
            },
            Duration::from_secs(30),
        )
        .expect("emit 10k plain signals");

    std::thread::sleep(Duration::from_millis(300));

    let first = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv resync")
        .expect("expected Resync");
    let dropped = match first {
        Event::Resync { dropped } => dropped,
        other => panic!("first event after flood must be Event::Resync, got {other:?}"),
    };
    let remaining: Vec<Event> = sub.try_iter().collect();
    assert!(
        !remaining.iter().any(|e| matches!(e, Event::Resync { .. })),
        "must yield exactly one Event::Resync for the stalled burst"
    );
    assert_eq!(
        dropped + remaining.len() as u64,
        10_000,
        "dropped ({dropped}) + remaining ({}) must equal 10,000",
        remaining.len()
    );
}

#[test]
fn watch_name_feeds_owner_cache_and_emits_name_owner() {
    let tb = TestBus::session_like().expect("TestBus");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let watched = "tech.moins.Test.WatchedName";
    let sub = bus.watch_name(watched).expect("watch_name");
    assert!(!bus.name_has_owner(watched).expect("initially unowned"));

    let mock = tb
        .spawn_mock(watched, MockScript::new())
        .expect("spawn mock");
    let ev = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv acquired")
        .expect("expected NameOwner");
    match ev {
        Event::NameOwner { name, owner } => {
            assert_eq!(name.as_ref(), watched);
            assert!(owner.is_some(), "owner must be Some after mock spawns");
        }
        other => panic!("expected NameOwner, got {other:?}"),
    }
    assert!(bus.name_has_owner(watched).expect("cached owned"));

    drop(mock);
    let ev2 = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv lost")
        .expect("expected NameOwner None");
    match ev2 {
        Event::NameOwner { name, owner } => {
            assert_eq!(name.as_ref(), watched);
            assert!(owner.is_none(), "owner must be None after mock drops");
        }
        other => panic!("expected NameOwner None, got {other:?}"),
    }
    assert!(!bus.name_has_owner(watched).expect("cached unowned"));
}

#[test]
fn d4_match_rule_quota_limits_exceeded_then_recovers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let limit_conf = dir.path().join("limits.conf");
    std::fs::write(
        &limit_conf,
        r#"<!DOCTYPE busconfig PUBLIC "-//freedesktop//DTD D-BUS Bus Configuration 1.0//EN"
 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
<busconfig>
  <limit name="max_match_rules_per_connection">3</limit>
</busconfig>
"#,
    )
    .expect("write limit conf");

    let tb = TestBus::system_like(&[limit_conf.as_path()]).expect("system_like");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let mut subs = Vec::new();
    let mut hit_limits = false;
    for i in 0..8 {
        let member = format!("Sig{i}");
        let rule = Match::signal()
            .interface("tech.moins.Test.Quota")
            .member(&member);
        match bus.subscribe(rule, SubOpts::default()) {
            Ok(s) => subs.push(s),
            Err(IpcError::Limits { .. }) => {
                hit_limits = true;
                break;
            }
            Err(other) => panic!("expected IpcError::Limits, got {other:?}"),
        }
    }
    assert!(
        hit_limits,
        "must hit LimitsExceeded under low match-rule quota"
    );
    assert!(!subs.is_empty());

    // Drop one subscription -> RemoveMatch runs -> next subscribe succeeds.
    subs.pop();
    let recovered = bus
        .subscribe(
            Match::signal()
                .interface("tech.moins.Test.Quota")
                .member("Recovered"),
            SubOpts::default(),
        )
        .expect("subscribe must recover after dropping a subscription");
    drop(recovered);
    drop(subs);
}

#[test]
fn subscription_into_stream_and_reentrancy_on_async_worker() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(SVC_NAME).await.expect("request_name");
            },
            Duration::from_secs(5),
        )
        .expect("request_name run");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let target = Target {
        dest: SVC_NAME,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "stream",
    };

    // R10: Subscription::recv() on an async worker must return IpcError::Reentrant.
    let sub_r10 = bus.watch_props(&target).expect("watch_props");
    let reentrant = ouro_test::exec()
        .run(async move { sub_r10.recv() }, Duration::from_secs(2))
        .expect("exec run");
    assert!(
        matches!(reentrant, Err(IpcError::Reentrant { .. })),
        "expected Reentrant on async worker, got {reentrant:?}"
    );

    // into_stream delivers events asynchronously.
    let sub_stream = bus.watch_props(&target).expect("watch_props stream");
    let mut changed = HashMap::new();
    changed.insert("StreamProp", zbus::Variant::from(123u32));
    emit_props_changed(&emitter, SVC_PATH, SVC_IFACE, changed, vec![]);

    let got = ouro_test::exec()
        .run(
            async move {
                use std::pin::pin;
                let mut stream = pin!(sub_stream.into_stream());
                std::future::poll_fn(|cx| futures_core::Stream::poll_next(stream.as_mut(), cx))
                    .await
            },
            Duration::from_secs(2),
        )
        .expect("stream run")
        .expect("stream item");

    match got {
        Event::Prop { prop, value, .. } => {
            assert_eq!(prop.as_ref(), "StreamProp");
            assert_eq!(u32::try_from(value.expect("v")).expect("u32"), 123);
        }
        other => panic!("expected Prop from stream, got {other:?}"),
    }
}
