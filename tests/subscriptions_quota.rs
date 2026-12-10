//! Name-watch cache, D4 match-rule quota, `into_stream`, and R10 reentrancy tests
//! (CORE-007 acceptances 5, 6, 7, 9, 18; R10, R11).

use std::collections::HashMap;
use std::time::Duration;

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
