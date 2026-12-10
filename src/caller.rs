//! Peer credential resolution ([`Caller`], [`caller`], [`caller_async`]).
//!
//! Resolves the sender's Unix UID (and optional PID / pidfd) via
//! `org.freedesktop.DBus.GetConnectionCredentials`. Fails closed whenever the sender header is
//! absent, the bus daemon returns an error, or `UnixUserID` is missing.

use std::os::fd::OwnedFd;
use std::time::Duration;

use ouro_runtime::error::Trace;
use zbus::fdo::ConnectionCredentials;
use zbus::message::Header;
use zbus::proxy::MethodFlags;

use crate::conn::{CallSpec, DBUS_DEST, DBUS_IFACE, DBUS_PATH, call_uncached, check_reentrancy};
use crate::error::{map_run_error, map_zbus_error};
use crate::{BusLabel, IpcError};

const CALLER_CRED_TIMEOUT: Duration = Duration::from_secs(2);

/// Resolved peer identity returned by [`caller`] and [`caller_async`].
///
/// ```
/// use ouro_ipc::Caller;
///
/// let c = Caller {
///     unique_name: ":1.42".to_owned(),
///     uid: 1000,
///     pid: Some(1234),
///     pidfd: None,
/// };
/// assert_eq!(c.uid, 1000);
/// ```
#[derive(Debug)]
pub struct Caller {
    /// Sender's unique D-Bus connection name (e.g. `":1.42"`).
    pub unique_name: String,
    /// Effective Unix UID reported by `GetConnectionCredentials` (`UnixUserID`).
    pub uid: u32,
    /// Process ID if reported by `GetConnectionCredentials` (`ProcessID`).
    pub pid: Option<u32>,
    /// Process file descriptor (`ProcessFD`) if provided by the bus daemon (e.g. `dbus-broker`).
    pub pidfd: Option<OwnedFd>,
}

/// Resolve the calling peer's credentials asynchronously inside an `#[zbus::interface]` method.
///
/// Fails closed if `hdr` has no sender, if `GetConnectionCredentials` errors, or if `UnixUserID`
/// is absent from the returned credentials dictionary.
///
/// ```no_run
/// use ouro_ipc::caller_async;
///
/// async fn check(conn: &zbus::Connection, hdr: &zbus::message::Header<'_>) -> Result<u32, ouro_ipc::IpcError> {
///     let peer = caller_async(conn, hdr).await?;
///     Ok(peer.uid)
/// }
/// ```
pub async fn caller_async(conn: &zbus::Connection, hdr: &Header<'_>) -> Result<Caller, IpcError> {
    let Some(sender) = hdr.sender() else {
        tracing::warn!(
            target: "ouro_ipc",
            "caller credentials unavailable: message header has no sender"
        );
        return Err(IpcError::Denied {
            what: "caller",
            trace: Trace::capture(),
        });
    };
    let sender_str = sender.as_str().to_owned();

    let spec = CallSpec {
        dest: DBUS_DEST,
        path: DBUS_PATH,
        iface: DBUS_IFACE,
        method: "GetConnectionCredentials",
        flags: MethodFlags::NO_AUTO_START,
        deadline: CALLER_CRED_TIMEOUT,
    };
    let creds: ConnectionCredentials =
        match call_uncached::<(&str,), ConnectionCredentials>(conn, &spec, &(&sender_str,)).await {
            Ok(c) => c,
            Err(Err(())) => return Err(IpcError::Timeout { what: "caller" }),
            Err(Ok(err)) => {
                tracing::warn!(
                    target: "ouro_ipc",
                    sender = %sender_str,
                    "GetConnectionCredentials failed; failing closed"
                );
                return Err(map_zbus_error(
                    &err,
                    "caller",
                    BusLabel::Session,
                    Some(DBUS_IFACE),
                ));
            }
        };

    let Some(uid) = creds.unix_user_id() else {
        tracing::warn!(
            target: "ouro_ipc",
            sender = %sender_str,
            "GetConnectionCredentials omitted UnixUserID; failing closed"
        );
        return Err(IpcError::Denied {
            what: "caller",
            trace: Trace::capture(),
        });
    };
    let pid = creds.process_id();
    let pidfd = creds.into_process_fd().map(OwnedFd::from);

    Ok(Caller {
        unique_name: sender_str,
        uid,
        pid,
        pidfd,
    })
}

/// Synchronously resolve the calling peer's credentials via `GetConnectionCredentials` (uid + pidfd).
///
/// Must not be called from an `ouro-runtime` async worker thread (R10); inside `async fn`
/// `#[zbus::interface]` methods, await [`caller_async`] instead.
///
/// ```no_run
/// use ouro_ipc::caller;
///
/// fn check(conn: &zbus::Connection, hdr: &zbus::message::Header<'_>) -> Result<u32, ouro_ipc::IpcError> {
///     let peer = caller(conn, hdr)?;
///     Ok(peer.uid)
/// }
/// ```
pub fn caller(conn: &zbus::Connection, hdr: &Header<'_>) -> Result<Caller, IpcError> {
    check_reentrancy("caller")?;
    let Some(sender) = hdr.sender() else {
        return Err(IpcError::Denied {
            what: "caller",
            trace: Trace::capture(),
        });
    };
    let sender_owned = sender.as_str().to_owned();
    let conn_clone = conn.clone();
    let ex = ouro_runtime::exec().map_err(|err| {
        tracing::error!(
            target: "ouro_ipc",
            error = %err,
            "ouro-runtime executor unavailable for caller()"
        );
        IpcError::Runtime {
            what: "caller",
            trace: Trace::capture(),
        }
    })?;

    ex.run(
        async move {
            let spec = CallSpec {
                dest: DBUS_DEST,
                path: DBUS_PATH,
                iface: DBUS_IFACE,
                method: "GetConnectionCredentials",
                flags: MethodFlags::NO_AUTO_START,
                deadline: CALLER_CRED_TIMEOUT,
            };
            let creds: ConnectionCredentials =
                match call_uncached::<(&str,), ConnectionCredentials>(
                    &conn_clone,
                    &spec,
                    &(&sender_owned,),
                )
                .await
                {
                    Ok(c) => c,
                    Err(Err(())) => return Err(IpcError::Timeout { what: "caller" }),
                    Err(Ok(err)) => {
                        return Err(map_zbus_error(
                            &err,
                            "caller",
                            BusLabel::Session,
                            Some(DBUS_IFACE),
                        ));
                    }
                };
            let Some(uid) = creds.unix_user_id() else {
                return Err(IpcError::Denied {
                    what: "caller",
                    trace: Trace::capture(),
                });
            };
            let pid = creds.process_id();
            let pidfd = creds.into_process_fd().map(OwnedFd::from);
            Ok(Caller {
                unique_name: sender_owned,
                uid,
                pid,
                pidfd,
            })
        },
        CALLER_CRED_TIMEOUT.saturating_add(Duration::from_millis(250)),
    )
    .map_err(|e| map_run_error(e, "caller"))?
}
