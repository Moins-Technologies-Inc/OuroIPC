//! Hermetic `ouro_ipc::portal` tests (CORE-007 acceptance 15, R7) + `#[ignore] live_portal_read`.

use std::time::Duration;

use ouro_ipc::portal::{Appearance, read_appearance, watch_appearance};
use ouro_ipc::{Bus, BusKind, Event, IpcConfig, IpcError, Match, SubOpts};
use ouro_test::dbus::{MockScript, MockStep, TestBus};

const PORTAL_DEST: &str = "org.freedesktop.portal.Desktop";
const PORTAL_PATH: &str = "/org/freedesktop/portal/desktop";
const PORTAL_IFACE: &str = "org.freedesktop.portal.Settings";
const APPEARANCE_NS: &str = "org.freedesktop.appearance";

fn wrap_variant(v: zbus::Variant<'_>) -> zbus::OwnedVariant {
    zbus::Variant::Variant(Box::new(v))
        .try_to_owned()
        .expect("wrap variant")
}

#[test]
fn portal_v2_read_one_returns_scripted_values() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new()
        .on(
            "Get",
            MockStep::Reply(wrap_variant(zbus::Variant::from(2u32))),
        )
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from(1u32))),
        )
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from(1u32))),
        )
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from(1u32))),
        );
    let _mock = tb.spawn_mock(PORTAL_DEST, script).expect("spawn portal");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let app = read_appearance(&bus).expect("read_appearance v2");
    assert_eq!(
        app,
        Appearance {
            color_scheme: 1,
            contrast: 1,
            reduced_motion: 1,
        }
    );
}

#[test]
fn portal_v1_read_fallback_unwraps_double_variant() {
    let tb = TestBus::session_like().expect("TestBus");
    // v1 Read(ss) -> v wraps the inner value in an extra Variant layer!
    let double_v = |n: u32| {
        let inner = zbus::Variant::Variant(Box::new(zbus::Variant::from(n)));
        wrap_variant(inner)
    };
    let script = MockScript::new()
        .on(
            "Get",
            MockStep::Reply(wrap_variant(zbus::Variant::from(1u32))),
        )
        .on("Read", MockStep::Reply(double_v(2)))
        .on("Read", MockStep::Reply(double_v(1)))
        .on("Read", MockStep::Reply(double_v(0)));
    let _mock = tb.spawn_mock(PORTAL_DEST, script).expect("spawn portal v1");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let app = read_appearance(&bus).expect("read_appearance v1");
    assert_eq!(
        app,
        Appearance {
            color_scheme: 2,
            contrast: 1,
            reduced_motion: 0,
        }
    );
}

#[test]
fn portal_absent_returns_service_unknown_without_activation() {
    let tb = TestBus::session_like()
        .expect("TestBus")
        .with_activatable(PORTAL_DEST)
        .expect("activatable portal");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let err = read_appearance(&bus).expect_err("absent portal must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { what: "portal", .. }),
        "expected ServiceUnknown, got {err:?}"
    );
    tb.assert_no_activation()
        .expect("portal read must never activate portal");
}

#[test]
fn portal_missing_and_unknown_keys_default_to_zero() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new()
        .on(
            "Get",
            MockStep::Reply(wrap_variant(zbus::Variant::from(2u32))),
        )
        // color-scheme: unknown value 99 -> normalized to 0
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from(99u32))),
        )
        // contrast: NotFound -> 0
        .on(
            "ReadOne",
            MockStep::Error {
                name: "org.freedesktop.portal.Error.NotFound".into(),
                message: "Requested setting not found".into(),
            },
        )
        // reduced-motion: unknown value 5 -> normalized to 0
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from(5u32))),
        );
    let _mock = tb.spawn_mock(PORTAL_DEST, script).expect("spawn portal");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let app = read_appearance(&bus).expect("read_appearance missing/unknown");
    assert_eq!(
        app,
        Appearance {
            color_scheme: 0,
            contrast: 0,
            reduced_motion: 0,
        }
    );
}

#[test]
fn portal_malformed_value_returns_bad_reply() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new()
        .on(
            "Get",
            MockStep::Reply(wrap_variant(zbus::Variant::from(2u32))),
        )
        .on(
            "ReadOne",
            MockStep::Reply(wrap_variant(zbus::Variant::from("not-a-u32"))),
        );
    let _mock = tb.spawn_mock(PORTAL_DEST, script).expect("spawn portal");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let err = read_appearance(&bus).expect_err("malformed value must fail");
    assert!(
        matches!(err, IpcError::BadReply { what: "portal", .. }),
        "expected BadReply, got {err:?}"
    );
}

#[test]
fn portal_watch_appearance_delivers_setting_changed() {
    let tb = TestBus::session_like().expect("TestBus");
    let emitter = tb.connect().expect("emitter");
    let e = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                e.request_name(PORTAL_DEST).await.expect("req portal");
            },
            Duration::from_secs(5),
        )
        .expect("req portal run");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let sub = watch_appearance(&bus).expect("watch_appearance");

    let emitter_clone = emitter.clone();
    ouro_test::exec()
        .run(
            async move {
                let val = zbus::Variant::from(1u32).try_to_owned().expect("v");
                let msg =
                    zbus::message::Message::signal(PORTAL_PATH, PORTAL_IFACE, "SettingChanged")
                        .build(&(APPEARANCE_NS, "color-scheme", val))
                        .expect("body");
                emitter_clone.send(&msg).await.expect("send SettingChanged");
            },
            Duration::from_secs(5),
        )
        .expect("emit SettingChanged");

    let ev = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv")
        .expect("expected SettingChanged");
    match ev {
        Event::Signal(msg) => {
            assert_eq!(
                msg.header().member().map(|m| m.as_str()),
                Some("SettingChanged")
            );
            let (ns, key, val): (String, String, zbus::OwnedVariant) = msg
                .body()
                .deserialize()
                .expect("deserialize SettingChanged");
            assert_eq!(ns, APPEARANCE_NS);
            assert_eq!(key, "color-scheme");
            assert_eq!(u32::try_from(val).expect("u32"), 1);
        }
        other => panic!("expected Event::Signal(SettingChanged), got {other:?}"),
    }
}

/// Real-service live smoke test against `xdg-desktop-portal` + `dbus-broker` on the test VM
/// (OuroIPC#4; NOT RUN on build host per owner decision 2026-11-24).
#[test]
#[ignore = "requires live xdg-desktop-portal + dbus-broker session on test VM (OuroHub#132)"]
fn live_portal_read() {
    let rt = ouro_runtime::init(ouro_runtime::AppInfo {
        name: "ipc-live-portal-smoke",
        version: "0.1.0",
        kind: ouro_runtime::AppKind::Test,
    })
    .expect("runtime init");
    let ex = ouro_runtime::exec().expect("exec");
    let bus = Bus::connect(&ex, BusKind::Session, &IpcConfig::default()).expect("session bus");
    let app = read_appearance(&bus).expect("live read_appearance");
    assert!(app.color_scheme <= 2);
    assert!(app.contrast <= 1);
    assert!(app.reduced_motion <= 1);
    let _sub = watch_appearance(&bus).expect("live watch_appearance");
    let _ = rt.shutdown();
}

#[test]
fn portal_watch_appearance_ignores_spoofed_peer_when_broad_signal_active() {
    let tb = TestBus::session_like().expect("TestBus");
    let real_portal = tb.connect().expect("real portal");
    let spoof_peer = tb.connect().expect("spoof peer");
    let rp = real_portal.clone();
    ouro_test::exec()
        .run(
            async move {
                rp.request_name(PORTAL_DEST).await.expect("req portal");
            },
            Duration::from_secs(5),
        )
        .expect("req portal run");

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let _broad = bus
        .subscribe(Match::signal(), SubOpts::default())
        .expect("broad subscribe");
    let sub = watch_appearance(&bus).expect("watch_appearance");

    let (sp, rp2) = (spoof_peer.clone(), real_portal.clone());
    ouro_test::exec()
        .run(
            async move {
                let spoof_val = zbus::Variant::from(2u32).try_to_owned().expect("v");
                let spoof_msg =
                    zbus::message::Message::signal(PORTAL_PATH, PORTAL_IFACE, "SettingChanged")
                        .build(&(APPEARANCE_NS, "color-scheme", spoof_val))
                        .expect("spoof body");
                sp.send(&spoof_msg).await.expect("send spoof");

                let real_val = zbus::Variant::from(1u32).try_to_owned().expect("v");
                let real_msg =
                    zbus::message::Message::signal(PORTAL_PATH, PORTAL_IFACE, "SettingChanged")
                        .build(&(APPEARANCE_NS, "color-scheme", real_val))
                        .expect("real body");
                rp2.send(&real_msg).await.expect("send real");
            },
            Duration::from_secs(5),
        )
        .expect("emit spoof + real");

    let ev = sub
        .recv_timeout(Duration::from_secs(2))
        .expect("recv")
        .expect("expected real SettingChanged");
    match ev {
        Event::Signal(msg) => {
            let (_ns, key, val): (String, String, zbus::OwnedVariant) = msg
                .body()
                .deserialize()
                .expect("deserialize SettingChanged");
            assert_eq!(key, "color-scheme");
            assert_eq!(
                u32::try_from(val).expect("u32"),
                1,
                "watch_appearance must ignore spoofed SettingChanged from non-owner peer"
            );
        }
        other => panic!("expected Event::Signal(SettingChanged), got {other:?}"),
    }
    assert!(
        sub.recv_timeout(Duration::from_millis(150))
            .expect("recv empty")
            .is_none(),
        "watch_appearance must not deliver any extra spoofed events"
    );
}
