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
fn watch_props_distinct_well_known_dests_isolated_and_tracks_handover() {
    let tb = TestBus::session_like().expect("TestBus");
    let peer_a = tb.connect().expect("peer_a");
    let peer_b = tb.connect().expect("peer_b");
    let peer_c = tb.connect().expect("peer_c");

    let dest_a = "tech.moins.Test.SharedA";
    let dest_b = "tech.moins.Test.SharedB";

    let (pa, pb) = (peer_a.clone(), peer_b.clone());
    ouro_test::exec()
        .run(
            async move {
                pa.request_name(dest_a).await.expect("req A");
                pb.request_name(dest_b).await.expect("req B");
            },
            Duration::from_secs(5),
        )
        .expect("request names");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let target_a = Target {
        dest: dest_a,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "sub_a",
    };
    let target_b = Target {
        dest: dest_b,
        path: SVC_PATH,
        iface: SVC_IFACE,
        what: "sub_b",
    };
    let sub_a = bus.watch_props(&target_a).expect("watch_props A");
    let sub_b = bus.watch_props(&target_b).expect("watch_props B");

    let mut ch_b = HashMap::new();
    ch_b.insert("FromB", zbus::Variant::from(2u32));
    emit_props_changed(&peer_b, SVC_PATH, SVC_IFACE, ch_b, vec![]);

    let mut ch_a = HashMap::new();
    ch_a.insert("FromA", zbus::Variant::from(1u32));
    emit_props_changed(&peer_a, SVC_PATH, SVC_IFACE, ch_a, vec![]);

    let ev_a = sub_a
        .recv_timeout(Duration::from_secs(2))
        .expect("recv A")
        .expect("expected Prop FromA");
    match ev_a {
        Event::Prop { prop, value, .. } => {
            assert_eq!(
                prop.as_ref(),
                "FromA",
                "sub_a must not receive signals from peer_b"
            );
            assert_eq!(u32::try_from(value.expect("val")).expect("u32"), 1);
        }
        other => panic!("expected Prop FromA, got {other:?}"),
    }
    assert!(
        sub_a
            .recv_timeout(Duration::from_millis(150))
            .expect("recv A empty")
            .is_none(),
        "sub_a must not have any cross-delivered event"
    );

    let ev_b = sub_b
        .recv_timeout(Duration::from_secs(2))
        .expect("recv B")
        .expect("expected Prop FromB");
    match ev_b {
        Event::Prop { prop, value, .. } => {
            assert_eq!(
                prop.as_ref(),
                "FromB",
                "sub_b must not receive signals from peer_a"
            );
            assert_eq!(u32::try_from(value.expect("val")).expect("u32"), 2);
        }
        other => panic!("expected Prop FromB, got {other:?}"),
    }
    assert!(
        sub_b
            .recv_timeout(Duration::from_millis(150))
            .expect("recv B empty")
            .is_none(),
        "sub_b must not have any cross-delivered event"
    );

    // Owner handover: peer_a releases dest_a and peer_c acquires dest_a.
    let (pa2, pc2) = (peer_a.clone(), peer_c.clone());
    ouro_test::exec()
        .run(
            async move {
                pa2.release_name(dest_a).await.expect("release A");
                pc2.request_name(dest_a).await.expect("req A by C");
            },
            Duration::from_secs(5),
        )
        .expect("handover");

    // Stale peer_a emits a signal; sub_a must drop it.
    let mut ch_stale = HashMap::new();
    ch_stale.insert("StaleFromOldA", zbus::Variant::from(99u32));
    emit_props_changed(&peer_a, SVC_PATH, SVC_IFACE, ch_stale, vec![]);

    // New owner peer_c emits a signal; sub_a must deliver it.
    let mut ch_new = HashMap::new();
    ch_new.insert("FromNewA", zbus::Variant::from(42u32));
    emit_props_changed(&peer_c, SVC_PATH, SVC_IFACE, ch_new, vec![]);

    let ev_new = sub_a
        .recv_timeout(Duration::from_secs(2))
        .expect("recv new A")
        .expect("expected Prop FromNewA");
    match ev_new {
        Event::Prop { prop, value, .. } => {
            assert_eq!(
                prop.as_ref(),
                "FromNewA",
                "sub_a must ignore old owner after handover"
            );
            assert_eq!(u32::try_from(value.expect("val")).expect("u32"), 42);
        }
        other => panic!("expected Prop FromNewA, got {other:?}"),
    }
}

#[test]
fn reconnected_event_precedes_post_reconnect_signals() {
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
    cfg.set_reconnect_backoff_ms(vec![20, 40]);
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

    tb.drop_connection(&old_unique).expect("drop_connection");
    std::thread::sleep(Duration::from_millis(30));

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_bg = std::sync::Arc::clone(&stop);
    let emitter_bg = emitter.clone();
    let bg = std::thread::spawn(move || {
        let mut n = 1u32;
        while !stop_bg.load(std::sync::atomic::Ordering::Relaxed) {
            let mut changed = HashMap::new();
            changed.insert("Tick", zbus::Variant::from(n));
            emit_props_changed(&emitter_bg, SVC_PATH, SVC_IFACE, changed, vec![]);
            n = n.wrapping_add(1);
            std::thread::sleep(Duration::from_millis(2));
        }
    });

    assert!(bus.name_has_owner(SVC_NAME).expect("reconnect call"));
    std::thread::sleep(Duration::from_millis(40));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    bg.join().expect("join emitter");

    let first = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv first")
        .expect("expected Reconnected first");
    assert!(
        matches!(first, Event::Reconnected),
        "Event::Reconnected must precede all post-reconnect events, got {first:?}"
    );
    let second = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv second")
        .expect("expected post-reconnect Prop");
    assert!(
        matches!(second, Event::Prop { .. }),
        "expected Event::Prop after Reconnected, got {second:?}"
    );
}

#[test]
fn runtime_shutdown_unblocks_subscription_recv_with_unavailable() {
    if std::env::var("OURO_IPC_TEST_SHUTDOWN_RECV").is_ok() {
        let addr = std::env::var("OURO_IPC_TEST_BUS_ADDR").expect("addr");
        let rt = ouro_runtime::init(ouro_runtime::AppInfo {
            name: "ipc-shutdown-recv",
            version: "0.1.0",
            kind: ouro_runtime::AppKind::Test,
        })
        .expect("runtime init");
        let ex = ouro_runtime::exec().expect("exec");
        let bus = Bus::connect(&ex, BusKind::Address(addr), &IpcConfig::default()).expect("bus");
        let sub = bus
            .subscribe(
                Match::signal().interface("tech.moins.Test.Shutdown"),
                SubOpts::default(),
            )
            .expect("subscribe");

        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let res = sub.recv();
            let _ = tx.send(res);
        });

        std::thread::sleep(Duration::from_millis(50));
        let _ = rt.shutdown();

        let res = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Subscription::recv must unblock on runtime shutdown");
        assert!(
            matches!(res, Err(IpcError::Unavailable { .. })),
            "expected Err(IpcError::Unavailable), got {res:?}"
        );
        handle.join().expect("join recv thread");
        return;
    }

    let tb = TestBus::session_like().expect("TestBus");
    let exe = std::env::current_exe().expect("current_exe");
    let output = Command::new(&exe)
        .args([
            "--exact",
            "runtime_shutdown_unblocks_subscription_recv_with_unavailable",
            "--nocapture",
        ])
        .env("OURO_IPC_TEST_SHUTDOWN_RECV", "1")
        .env("OURO_IPC_TEST_BUS_ADDR", &tb.address)
        .output()
        .expect("spawn shutdown child");
    assert!(
        output.status.success(),
        "shutdown child failed: status={:?}\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
