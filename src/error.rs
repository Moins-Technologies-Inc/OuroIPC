//! Typed, secret-free error enum [`IpcError`] and `zbus::Error`/`fdo::Error` mapping (Q2, E227).

use std::io;

use ouro_runtime::RunError;
use ouro_runtime::error::Trace;
use thiserror::Error;
use zbus::fdo;

/// Identifies which bus an [`IpcError::Unavailable`] occurred on (without leaking socket paths).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BusLabel {
    /// The system D-Bus daemon.
    System,
    /// The user session D-Bus daemon.
    Session,
    /// An explicit address (e.g. a private test bus).
    Address,
}

/// Reason a target service was unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceUnknownReason {
    /// No peer currently owns the well-known name (and `NO_AUTO_START` prevented activation).
    NotRunning,
    /// Explicit activation via [`crate::Bus::start_service`] failed to spawn the service.
    Activation,
}

/// Typed, secret-free IPC error returned by all `ouro-ipc` operations.
///
/// Expected outcomes (`ServiceUnknown`, `Timeout`, `NeedsInteraction`, `NotAuthorized`,
/// `ForwardedPrivileged`) are declared in `discipline.toml` and carry no [`Trace`].
/// Failure variants carry [`Trace`] (captured in debug builds) and never include remote
/// message bodies or free-form remote error text in [`std::fmt::Display`].
#[derive(Debug, Error)]
pub enum IpcError {
    /// Target bus is not reachable or disconnected.
    #[error("{what}: D-Bus unavailable")]
    Unavailable {
        /// Static subsystem label.
        what: &'static str,
        /// Which bus failed.
        bus: BusLabel,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Target service is not running (or failed explicit activation).
    #[error("{what}: {}", match reason {
        ServiceUnknownReason::NotRunning => "service not running",
        ServiceUnknownReason::Activation => "could not start",
    })]
    ServiceUnknown {
        /// Static subsystem label.
        what: &'static str,
        /// Why the service is unavailable.
        reason: ServiceUnknownReason,
    },
    /// Explicit service activation was refused by the allow-list policy (R7).
    #[error("{what}: activation refused for {name}")]
    ActivationRefused {
        /// Static subsystem label.
        what: &'static str,
        /// Refused well-known bus name.
        name: String,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Call exceeded its [`crate::CallOpts`] deadline or received `NoReply`.
    #[error("{what}: timed out")]
    Timeout {
        /// Static subsystem label.
        what: &'static str,
    },
    /// Bus policy or service denied access (`AccessDenied` / `AuthFailed`).
    #[error("{what}: not permitted")]
    Denied {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Service requires interactive authorisation (`InteractiveAuthorizationRequired`).
    #[error("{what}: needs authorisation")]
    NeedsInteraction {
        /// Static subsystem label.
        what: &'static str,
    },
    /// Polkit authorisation was dismissed or not granted.
    #[error("{what}: authorisation was not granted")]
    NotAuthorized {
        /// Static subsystem label.
        what: &'static str,
    },
    /// Remote peer does not implement the expected interface or member.
    #[error("{what}: incompatible interface ({iface})")]
    VersionMismatch {
        /// Static subsystem label.
        what: &'static str,
        /// Interface name that did not match.
        iface: String,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Reply body or signature did not match the expected type.
    #[error("{what}: unexpected reply")]
    BadReply {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Caller supplied an invalid bus name, object path, interface name, or member name.
    #[error("{what}: invalid {field}")]
    InvalidTarget {
        /// Static subsystem label.
        what: &'static str,
        /// Which target field failed validation.
        field: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Blocking IPC call attempted from an `ouro-runtime` async worker thread (R10).
    #[error("{what}: reentrant blocking IPC call on async worker")]
    Reentrant {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Privileged or interactive call refused under `Origin::Forwarded` or `Origin::Module` (R19).
    #[error("{what}: confirm this in the app")]
    ForwardedPrivileged {
        /// Static subsystem label.
        what: &'static str,
    },
    /// Conflicting R19 allow-list registration for a destination.
    #[error("R19 allow-list conflict for {dest}")]
    R19Conflict {
        /// Destination name with conflicting registration.
        dest: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Underlying `ouro-runtime` executor is unavailable or shutting down.
    #[error("{what}: background tasks stopped")]
    Runtime {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// D-Bus daemon quota exceeded (`LimitsExceeded`).
    #[error("{what}: too many watches")]
    Limits {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
    /// OS-level I/O resource error (e.g. `EMFILE`).
    #[error("{what}: resource limit")]
    Io {
        /// Static subsystem label.
        what: &'static str,
        /// OS error kind.
        kind: io::ErrorKind,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Other remote D-Bus error name (message text is intentionally excluded).
    #[error("{what}: D-Bus error ({name})")]
    Remote {
        /// Static subsystem label.
        what: &'static str,
        /// D-Bus error name only (never the error message text).
        name: String,
        /// Creation-site trace.
        trace: Trace,
    },
    /// Other local D-Bus wire or protocol error.
    #[error("{what}: D-Bus protocol error")]
    Protocol {
        /// Static subsystem label.
        what: &'static str,
        /// Creation-site trace.
        trace: Trace,
    },
}

const ERR_EMFILE: i32 = 24;
const ERR_ENFILE: i32 = 23;

pub(crate) fn is_fd_limit_io(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(ERR_EMFILE | ERR_ENFILE))
}

pub(crate) fn is_fd_limit_zbus(err: &zbus::Error) -> bool {
    match err {
        zbus::Error::InputOutput(io_err) | zbus::Error::Connection(io_err, _) => {
            is_fd_limit_io(io_err)
        }
        _ => false,
    }
}

pub(crate) fn is_connection_error(err: &zbus::Error) -> bool {
    match err {
        zbus::Error::InputOutput(io_err) => matches!(
            io_err.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::NotConnected
                | io::ErrorKind::UnexpectedEof
        ),
        zbus::Error::Connection(_, _) | zbus::Error::Handshake(_) => true,
        zbus::Error::FDO(fdo_err) => matches!(
            fdo_err.as_ref(),
            fdo::Error::Disconnected(_) | fdo::Error::NoServer(_)
        ),
        zbus::Error::MethodError(name, _, _) => {
            name.as_str() == "org.freedesktop.DBus.Error.Disconnected"
        }
        _ => false,
    }
}

pub(crate) fn map_run_error(err: RunError, what: &'static str) -> IpcError {
    match err {
        RunError::Timeout => IpcError::Timeout { what },
        RunError::Reentrant { trace } => IpcError::Reentrant { what, trace },
        RunError::Io { source, trace } => IpcError::Io {
            what,
            kind: source.kind(),
            trace,
        },
        RunError::Panicked { .. } | RunError::ShuttingDown | _ => IpcError::Runtime {
            what,
            trace: Trace::capture(),
        },
    }
}

fn map_error_name(name: &str, what: &'static str, bus: BusLabel, iface: Option<&str>) -> IpcError {
    if name.starts_with("org.freedesktop.DBus.Error.Spawn.") {
        return IpcError::ServiceUnknown {
            what,
            reason: ServiceUnknownReason::Activation,
        };
    }
    match name {
        "org.freedesktop.DBus.Error.ServiceUnknown"
        | "org.freedesktop.DBus.Error.NameHasNoOwner" => IpcError::ServiceUnknown {
            what,
            reason: ServiceUnknownReason::NotRunning,
        },
        "org.freedesktop.DBus.Error.NoReply"
        | "org.freedesktop.DBus.Error.Timeout"
        | "org.freedesktop.DBus.Error.TimedOut" => IpcError::Timeout { what },
        "org.freedesktop.DBus.Error.AccessDenied" | "org.freedesktop.DBus.Error.AuthFailed" => {
            IpcError::Denied {
                what,
                trace: Trace::capture(),
            }
        }
        "org.freedesktop.DBus.Error.InteractiveAuthorizationRequired" => {
            IpcError::NeedsInteraction { what }
        }
        "tech.moins.Ouro.Privileged.Error.NotAuthorized"
        | "org.freedesktop.PolicyKit1.Error.NotAuthorized" => IpcError::NotAuthorized { what },
        "org.freedesktop.DBus.Error.UnknownMethod"
        | "org.freedesktop.DBus.Error.UnknownInterface"
        | "org.freedesktop.DBus.Error.UnknownObject"
        | "org.freedesktop.DBus.Error.UnknownProperty" => IpcError::VersionMismatch {
            what,
            iface: iface.unwrap_or("unknown").to_owned(),
            trace: Trace::capture(),
        },
        "org.freedesktop.DBus.Error.LimitsExceeded" => IpcError::Limits {
            what,
            trace: Trace::capture(),
        },
        "org.freedesktop.DBus.Error.Disconnected"
        | "org.freedesktop.DBus.Error.NoServer"
        | "org.freedesktop.DBus.Error.BadAddress"
        | "org.freedesktop.DBus.Error.NoNetwork" => IpcError::Unavailable {
            what,
            bus,
            trace: Trace::capture(),
        },
        "org.freedesktop.DBus.Error.InvalidSignature"
        | "org.freedesktop.DBus.Error.InconsistentMessage" => IpcError::BadReply {
            what,
            trace: Trace::capture(),
        },
        "org.freedesktop.DBus.Error.IOError" => IpcError::Io {
            what,
            kind: io::ErrorKind::Other,
            trace: Trace::capture(),
        },
        other => IpcError::Remote {
            what,
            name: other.to_owned(),
            trace: Trace::capture(),
        },
    }
}

/// Map a [`zbus::fdo::Error`] into a secret-free [`IpcError`].
#[must_use]
pub fn map_fdo_error(
    err: &fdo::Error,
    what: &'static str,
    bus: BusLabel,
    iface: Option<&str>,
) -> IpcError {
    match err {
        fdo::Error::ZBus(inner) => map_zbus_error(inner, what, bus, iface),
        fdo::Error::ServiceUnknown(_) | fdo::Error::NameHasNoOwner(_) => IpcError::ServiceUnknown {
            what,
            reason: ServiceUnknownReason::NotRunning,
        },
        fdo::Error::SpawnExecFailed(_)
        | fdo::Error::SpawnForkFailed(_)
        | fdo::Error::SpawnChildExited(_)
        | fdo::Error::SpawnChildSignaled(_)
        | fdo::Error::SpawnFailed(_)
        | fdo::Error::SpawnFailedToSetup(_)
        | fdo::Error::SpawnConfigInvalid(_)
        | fdo::Error::SpawnServiceNotValid(_)
        | fdo::Error::SpawnServiceNotFound(_)
        | fdo::Error::SpawnPermissionsInvalid(_)
        | fdo::Error::SpawnFileInvalid(_)
        | fdo::Error::SpawnNoMemory(_) => IpcError::ServiceUnknown {
            what,
            reason: ServiceUnknownReason::Activation,
        },
        fdo::Error::NoReply(_) | fdo::Error::Timeout(_) | fdo::Error::TimedOut(_) => {
            IpcError::Timeout { what }
        }
        fdo::Error::AccessDenied(_) | fdo::Error::AuthFailed(_) => IpcError::Denied {
            what,
            trace: Trace::capture(),
        },
        fdo::Error::InteractiveAuthorizationRequired(_) => IpcError::NeedsInteraction { what },
        fdo::Error::UnknownMethod(_)
        | fdo::Error::UnknownInterface(_)
        | fdo::Error::UnknownObject(_)
        | fdo::Error::UnknownProperty(_) => IpcError::VersionMismatch {
            what,
            iface: iface.unwrap_or("unknown").to_owned(),
            trace: Trace::capture(),
        },
        fdo::Error::LimitsExceeded(_) => IpcError::Limits {
            what,
            trace: Trace::capture(),
        },
        fdo::Error::Disconnected(_)
        | fdo::Error::NoServer(_)
        | fdo::Error::BadAddress(_)
        | fdo::Error::NoNetwork(_) => IpcError::Unavailable {
            what,
            bus,
            trace: Trace::capture(),
        },
        fdo::Error::InvalidSignature(_) | fdo::Error::InconsistentMessage(_) => {
            IpcError::BadReply {
                what,
                trace: Trace::capture(),
            }
        }
        fdo::Error::IOError(_) => IpcError::Io {
            what,
            kind: io::ErrorKind::Other,
            trace: Trace::capture(),
        },
        other => {
            let name = zbus::DBusError::name(other);
            map_error_name(name.as_str(), what, bus, iface)
        }
    }
}

/// Map a [`zbus::Error`] into a secret-free [`IpcError`].
#[must_use]
pub fn map_zbus_error(
    err: &zbus::Error,
    what: &'static str,
    bus: BusLabel,
    iface: Option<&str>,
) -> IpcError {
    match err {
        zbus::Error::FDO(fdo_err) => map_fdo_error(fdo_err, what, bus, iface),
        zbus::Error::MethodError(name, _, _) => map_error_name(name.as_str(), what, bus, iface),
        zbus::Error::DBus(dbus_err) => map_error_name(dbus_err.name().as_str(), what, bus, iface),
        zbus::Error::Unsupported => IpcError::Runtime {
            what,
            trace: Trace::capture(),
        },
        zbus::Error::Address(_) | zbus::Error::Handshake(_) => IpcError::Unavailable {
            what,
            bus,
            trace: Trace::capture(),
        },
        zbus::Error::Connection(io_err, _) => {
            if is_fd_limit_io(io_err) {
                IpcError::Io {
                    what,
                    kind: io_err.kind(),
                    trace: Trace::capture(),
                }
            } else {
                IpcError::Unavailable {
                    what,
                    bus,
                    trace: Trace::capture(),
                }
            }
        }
        zbus::Error::InputOutput(io_err) => {
            if is_fd_limit_io(io_err) {
                return IpcError::Io {
                    what,
                    kind: io_err.kind(),
                    trace: Trace::capture(),
                };
            }
            match io_err.kind() {
                io::ErrorKind::NotFound
                | io::ErrorKind::ConnectionRefused
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::BrokenPipe
                | io::ErrorKind::NotConnected
                | io::ErrorKind::UnexpectedEof => IpcError::Unavailable {
                    what,
                    bus,
                    trace: Trace::capture(),
                },
                kind => IpcError::Io {
                    what,
                    kind,
                    trace: Trace::capture(),
                },
            }
        }
        zbus::Error::SignatureMismatch(_, _)
        | zbus::Error::InvalidReply
        | zbus::Error::IncorrectType
        | zbus::Error::MissingField
        | zbus::Error::InvalidField
        | zbus::Error::OutOfBounds
        | zbus::Error::ExcessData
        | zbus::Error::EmptyStructure
        | zbus::Error::PaddingNot0(_)
        | zbus::Error::IncorrectEndian
        | zbus::Error::MaxDepthExceeded(_)
        | zbus::Error::Utf8(_)
        | zbus::Error::SignatureParse(_)
        | zbus::Error::UnknownFd => {
            tracing::debug!(target: "ouro_ipc", what, "unexpected D-Bus reply signature or wire shape");
            IpcError::BadReply {
                what,
                trace: Trace::capture(),
            }
        }
        zbus::Error::InvalidObjectPath => IpcError::InvalidTarget {
            what,
            field: "path",
            trace: Trace::capture(),
        },
        zbus::Error::InvalidName(_) => IpcError::InvalidTarget {
            what,
            field: "name",
            trace: Trace::capture(),
        },
        _ => IpcError::Protocol {
            what,
            trace: Trace::capture(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use zbus::names::OwnedErrorName;

    const SECRET: &str = "SUPER-SECRET-TOKEN-9999";

    type ErrPred = fn(&IpcError) -> bool;

    #[test]
    fn fdo_error_mapping_table_and_secret_free_display() {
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
}
