use super::*;
use ouro_test::log::{CaptureLayer, assert_no_secret_fields};
use std::sync::{Arc, Mutex};
use tracing::Level;
use zbus::names::OwnedErrorName;

const SECRET: &str = "SUPER-SECRET-TOKEN-9999";

static TRACING_LOCK: Mutex<()> = Mutex::new(());

type ErrPred = fn(&IpcError) -> bool;

#[test]
fn fdo_error_mapping_table_and_secret_free_display() {
    let _guard = TRACING_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let cases: Vec<(fdo::Error, ErrPred)> = vec![
        (fdo::Error::ServiceUnknown(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::ServiceUnknown {
                    reason: ServiceUnknownReason::NotRunning,
                    ..
                }
            )
        }),
        (fdo::Error::NameHasNoOwner(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::ServiceUnknown {
                    reason: ServiceUnknownReason::NotRunning,
                    ..
                }
            )
        }),
        (fdo::Error::SpawnExecFailed(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::ServiceUnknown {
                    reason: ServiceUnknownReason::Activation,
                    ..
                }
            )
        }),
        (fdo::Error::SpawnServiceNotFound(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::ServiceUnknown {
                    reason: ServiceUnknownReason::Activation,
                    ..
                }
            )
        }),
        (fdo::Error::NoReply(SECRET.into()), |e| {
            matches!(e, IpcError::Timeout { .. })
        }),
        (fdo::Error::Timeout(SECRET.into()), |e| {
            matches!(e, IpcError::Timeout { .. })
        }),
        (fdo::Error::TimedOut(SECRET.into()), |e| {
            matches!(e, IpcError::Timeout { .. })
        }),
        (fdo::Error::AccessDenied(SECRET.into()), |e| {
            matches!(e, IpcError::Denied { .. })
        }),
        (fdo::Error::AuthFailed(SECRET.into()), |e| {
            matches!(e, IpcError::Denied { .. })
        }),
        (
            fdo::Error::InteractiveAuthorizationRequired(SECRET.into()),
            |e| matches!(e, IpcError::NeedsInteraction { .. }),
        ),
        (fdo::Error::UnknownMethod(SECRET.into()), |e| {
            matches!(e, IpcError::VersionMismatch { .. })
        }),
        (fdo::Error::UnknownInterface(SECRET.into()), |e| {
            matches!(e, IpcError::VersionMismatch { .. })
        }),
        (fdo::Error::LimitsExceeded(SECRET.into()), |e| {
            matches!(e, IpcError::Limits { .. })
        }),
        (fdo::Error::Disconnected(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::Unavailable {
                    bus: BusLabel::Session,
                    ..
                }
            )
        }),
        (fdo::Error::NoServer(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::Unavailable {
                    bus: BusLabel::Session,
                    ..
                }
            )
        }),
        (fdo::Error::BadAddress(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::Unavailable {
                    bus: BusLabel::Session,
                    ..
                }
            )
        }),
        (fdo::Error::InvalidSignature(SECRET.into()), |e| {
            matches!(e, IpcError::BadReply { .. })
        }),
        (fdo::Error::InconsistentMessage(SECRET.into()), |e| {
            matches!(e, IpcError::BadReply { .. })
        }),
        (fdo::Error::IOError(SECRET.into()), |e| {
            matches!(e, IpcError::Io { .. })
        }),
        (
            fdo::Error::Failed(SECRET.into()),
            |e| matches!(e, IpcError::Remote { name, .. } if name == "org.freedesktop.DBus.Error.Failed"),
        ),
    ];

    for (fdo_err, check) in cases {
        let mapped = map_fdo_error(&fdo_err, "net", BusLabel::Session, Some("org.test.Iface"));
        let disp = mapped.to_string();
        assert!(
            !disp.contains(SECRET),
            "Display leaked secret for {fdo_err:?}: {disp}"
        );
        assert!(disp.starts_with("net: "), "missing what prefix: {disp}");
        assert!(
            check(&mapped),
            "unexpected mapping for {fdo_err:?}: {mapped:?}"
        );
    }
}

#[test]
fn zbus_error_mapping_table_and_secret_free_display() {
    let _guard = TRACING_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dummy_msg = zbus::Message::method_call("/a", "Ping")
        .build(&())
        .expect("dummy msg");

    let method_err = |name: &str| {
        zbus::Error::MethodError(
            OwnedErrorName::try_from(name).expect("valid error name"),
            Some(SECRET.to_owned()),
            dummy_msg.clone(),
        )
    };

    let cases: Vec<(zbus::Error, ErrPred)> = vec![
        (zbus::Error::Unsupported, |e| {
            matches!(e, IpcError::Runtime { .. })
        }),
        (zbus::Error::Address(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::Unavailable {
                    bus: BusLabel::System,
                    ..
                }
            )
        }),
        (zbus::Error::Handshake(SECRET.into()), |e| {
            matches!(
                e,
                IpcError::Unavailable {
                    bus: BusLabel::System,
                    ..
                }
            )
        }),
        (zbus::Error::InvalidReply, |e| {
            matches!(e, IpcError::BadReply { .. })
        }),
        (zbus::Error::IncorrectType, |e| {
            matches!(e, IpcError::BadReply { .. })
        }),
        (
            zbus::Error::SignatureMismatch(zbus::Signature::U32, SECRET.into()),
            |e| matches!(e, IpcError::BadReply { .. }),
        ),
        (zbus::Error::InvalidObjectPath, |e| {
            matches!(e, IpcError::InvalidTarget { .. })
        }),
        (
            zbus::Error::InputOutput(Arc::new(io::Error::new(
                io::ErrorKind::ConnectionReset,
                SECRET,
            ))),
            |e| matches!(e, IpcError::Unavailable { .. }),
        ),
        (
            zbus::Error::InputOutput(Arc::new(io::Error::from_raw_os_error(24))),
            |e| matches!(e, IpcError::Io { .. }),
        ),
        (
            method_err("org.freedesktop.DBus.Error.ServiceUnknown"),
            |e| {
                matches!(
                    e,
                    IpcError::ServiceUnknown {
                        reason: ServiceUnknownReason::NotRunning,
                        ..
                    }
                )
            },
        ),
        (
            method_err("org.freedesktop.DBus.Error.InteractiveAuthorizationRequired"),
            |e| matches!(e, IpcError::NeedsInteraction { .. }),
        ),
        (
            method_err("tech.moins.Ouro.Privileged.Error.NotAuthorized"),
            |e| matches!(e, IpcError::NotAuthorized { .. }),
        ),
        (
            method_err("org.freedesktop.PolicyKit1.Error.NotAuthorized"),
            |e| matches!(e, IpcError::NotAuthorized { .. }),
        ),
        (method_err("org.freedesktop.DBus.Error.AccessDenied"), |e| {
            matches!(e, IpcError::Denied { .. })
        }),
        (method_err("org.freedesktop.DBus.Error.NoReply"), |e| {
            matches!(e, IpcError::Timeout { .. })
        }),
        (
            method_err("org.freedesktop.DBus.Error.LimitsExceeded"),
            |e| matches!(e, IpcError::Limits { .. }),
        ),
        (
            method_err("org.example.CustomError"),
            |e| matches!(e, IpcError::Remote { name, .. } if name == "org.example.CustomError"),
        ),
    ];

    for (zerr, check) in cases {
        let mapped = map_zbus_error(&zerr, "sys", BusLabel::System, Some("org.test.Iface"));
        let disp = mapped.to_string();
        assert!(
            !disp.contains(SECRET),
            "Display leaked secret for {zerr:?}: {disp}"
        );
        assert!(disp.starts_with("sys: "), "missing what prefix: {disp}");
        assert!(
            check(&mapped),
            "unexpected mapping for {zerr:?}: {mapped:?}"
        );
    }
}

#[test]
fn error_mapping_emits_expected_tracing_events() {
    let _guard = TRACING_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (layer, captured) = CaptureLayer::with_stderr_mirror(false);
    captured.register_secret(SECRET);

    layer.with_default(|| {
        tracing::callsite::rebuild_interest_cache();
        let e1 = map_run_error(RunError::ShuttingDown, "ipc");
        assert!(matches!(e1, IpcError::Runtime { what: "ipc", .. }));
        let e2 = map_run_error(
            RunError::Panicked {
                name: "exec.run",
                trace: Trace::capture(),
            },
            "ipc",
        );
        assert!(matches!(e2, IpcError::Runtime { what: "ipc", .. }));
        let e3 = map_zbus_error(&zbus::Error::Unsupported, "ipc", BusLabel::Session, None);
        assert!(matches!(e3, IpcError::Runtime { what: "ipc", .. }));
        let e4 = map_zbus_error(
            &zbus::Error::SignatureMismatch(zbus::Signature::U32, SECRET.into()),
            "ipc",
            BusLabel::Session,
            None,
        );
        assert!(matches!(e4, IpcError::BadReply { what: "ipc", .. }));
    });

    assert_no_secret_fields(&captured);

    let events = captured.events();
    let error_events: Vec<_> = events
        .iter()
        .filter(|e| e.level == Level::ERROR && e.target == "ouro_ipc")
        .collect();
    assert_eq!(
        error_events.len(),
        3,
        "expected 3 ERROR events (ShuttingDown, Panicked, Unsupported), got {events:?}"
    );

    let sig_event = events.iter().find(|e| {
        e.level == Level::DEBUG
            && e.target == "ouro_ipc"
            && e.fields.get("signature").map(String::as_str) == Some("u")
    });
    assert!(
        sig_event.is_some(),
        "expected DEBUG event with signature = \"u\", got {events:?}"
    );
}
