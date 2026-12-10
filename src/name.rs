//! Queued, replaceable, and unique D-Bus well-known name ownership (`own_name`, `NameGuard`,
//! `NameMode`, `NameState`, `NameEvent`; CORE-007 acceptance 16, R14).

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use ouro_runtime::error::Trace;
use zbus::names::WellKnownName;
use zbus::proxy::MethodFlags;
use zbus::{AsyncDrop, MessageStream};

use crate::conn::{
    BusInner, CallSpec, DBUS_DEST, DBUS_IFACE, DBUS_PATH, call_uncached, check_reentrancy,
    get_or_connect, invalidate_connection,
};
use crate::error::{is_connection_error, map_run_error, map_zbus_error};
use crate::sub::{
    Match, STREAM_MAX_QUEUED, SenderFilter, SpawnSubSpec, SubMode, Subscription, spawn_subscription,
};
use crate::{CallOpts, IpcError};

const REQUEST_NAME_ALLOW_REPLACEMENT: u32 = 0x1;
const REQUEST_NAME_DO_NOT_QUEUE: u32 = 0x4;

const REPLY_PRIMARY_OWNER: u32 = 1;
const REPLY_IN_QUEUE: u32 = 2;
const REPLY_EXISTS: u32 = 3;
const REPLY_ALREADY_OWNER: u32 = 4;

const STATE_OWNER: u8 = 0;
const STATE_IN_QUEUE: u8 = 1;
const STATE_LOST: u8 = 2;

/// Ownership mode for [`crate::Bus::own_name`] (R14).
///
/// ```
/// use ouro_ipc::NameMode;
///
/// assert_ne!(NameMode::Unique, NameMode::Queued);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameMode {
    /// Fail immediately with [`IpcError::NameExists`] if another peer owns the name (`DO_NOT_QUEUE`).
    Unique,
    /// Fail if already owned, and allow a later peer with `REPLACE_EXISTING` to take over
    /// (`ALLOW_REPLACEMENT | DO_NOT_QUEUE`).
    Replaceable,
    /// Enter the D-Bus owner queue without replacing the current owner (neither `DO_NOT_QUEUE`
    /// nor `REPLACE_EXISTING`; R14).
    Queued,
}

impl NameMode {
    const fn request_flags(self) -> u32 {
        match self {
            Self::Unique => REQUEST_NAME_DO_NOT_QUEUE,
            Self::Replaceable => REQUEST_NAME_ALLOW_REPLACEMENT | REQUEST_NAME_DO_NOT_QUEUE,
            Self::Queued => 0,
        }
    }
}

/// Current ownership state reported by [`NameGuard::state`].
///
/// ```
/// use ouro_ipc::NameState;
///
/// assert_ne!(NameState::Owner, NameState::InQueue);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameState {
    /// This connection is currently the primary owner of the name.
    Owner,
    /// This connection is queued waiting to become the primary owner.
    InQueue,
    /// Ownership was lost (replaced or disconnected).
    Lost,
}

/// Ownership transition event delivered on [`NameGuard::events`] as [`crate::Event::Name`].
///
/// ```
/// use ouro_ipc::NameEvent;
///
/// assert_ne!(NameEvent::Acquired, NameEvent::Lost);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameEvent {
    /// This connection acquired primary ownership of the name.
    Acquired,
    /// This connection lost primary ownership of the name.
    Lost,
}

pub(crate) const fn encode_name_state(state: NameState) -> u8 {
    match state {
        NameState::Owner => STATE_OWNER,
        NameState::InQueue => STATE_IN_QUEUE,
        NameState::Lost => STATE_LOST,
    }
}

const fn decode_name_state(raw: u8) -> NameState {
    match raw {
        STATE_OWNER => NameState::Owner,
        STATE_IN_QUEUE => NameState::InQueue,
        _ => NameState::Lost,
    }
}

/// RAII guard for a D-Bus well-known name acquired via [`crate::Bus::own_name`] (R14).
///
/// Dropping `NameGuard` calls `org.freedesktop.DBus.ReleaseName` (releasing ownership or
/// leaving the queue) and removes its `NameAcquired`/`NameLost` match rules.
pub struct NameGuard {
    name: String,
    state: Arc<AtomicU8>,
    conn: zbus::Connection,
    sub: Subscription,
    inner: Arc<BusInner>,
}

impl std::fmt::Debug for NameGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NameGuard")
            .field("name", &self.name)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl NameGuard {
    /// Return the well-known name guarded by this handle.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Return the current ownership state ([`NameState::Owner`], [`NameState::InQueue`], or
    /// [`NameState::Lost`]).
    #[must_use]
    pub fn state(&self) -> NameState {
        decode_name_state(self.state.load(Ordering::Acquire))
    }

    /// Access the [`Subscription`] delivering [`crate::Event::Name`] transitions in order.
    #[must_use]
    pub fn events(&self) -> &Subscription {
        &self.sub
    }
}

impl Drop for NameGuard {
    fn drop(&mut self) {
        if self.state() == NameState::Lost || self.conn.is_closed() {
            return;
        }
        let conn = self.conn.clone();
        let name = self.name.clone();
        let release_fut = async move {
            if !conn.is_closed() {
                let spec = CallSpec {
                    dest: DBUS_DEST,
                    path: DBUS_PATH,
                    iface: DBUS_IFACE,
                    method: "ReleaseName",
                    flags: MethodFlags::NO_AUTO_START,
                    deadline: Duration::from_millis(500),
                };
                if let Err(err) = call_uncached::<(&str,), u32>(&conn, &spec, &(&name,)).await {
                    tracing::debug!(
                        target: "ouro_ipc",
                        name = %name,
                        ?err,
                        "ReleaseName during NameGuard drop did not complete"
                    );
                }
            }
        };

        if ouro_runtime::on_async_worker() {
            drop(self.inner.exec.async_spawn("ipc.release_name", release_fut));
        } else if let Err(err) = self.inner.exec.run(release_fut, Duration::from_millis(750)) {
            tracing::debug!(
                target: "ouro_ipc",
                name = %self.name,
                error = %err,
                "ReleaseName wait during NameGuard drop ended early"
            );
        }
    }
}

pub(crate) fn own_name_impl(
    inner: &Arc<BusInner>,
    name: &str,
    mode: NameMode,
) -> Result<NameGuard, IpcError> {
    if WellKnownName::try_from(name).is_err() {
        return Err(IpcError::InvalidTarget {
            what: "ipc",
            field: "dest",
            trace: Trace::capture(),
        });
    }
    check_reentrancy("ipc")?;

    let acquired_rule = Match::signal()
        .sender(DBUS_DEST)
        .path(DBUS_PATH)
        .interface(DBUS_IFACE)
        .member("NameAcquired")
        .arg0(name)
        .to_owned_match_rule("ipc")?;
    let lost_rule = Match::signal()
        .sender(DBUS_DEST)
        .path(DBUS_PATH)
        .interface(DBUS_IFACE)
        .member("NameLost")
        .arg0(name)
        .to_owned_match_rule("ipc")?;

    let bus_label = inner.kind.label();
    let call_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    let outer_deadline = call_timeout
        .saturating_mul(3)
        .saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let target_name = name.to_owned();
    let flags = mode.request_flags();
    let cfg_cap = usize::try_from(*inner.cfg.subscription_queue()).unwrap_or(256);
    let capacity = NonZeroUsize::new(cfg_cap).unwrap_or(NonZeroUsize::MIN);

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, "ipc", true).await?;

                // R14: subscribe to NameAcquired and NameLost BEFORE RequestName so an
                // immediate grant or immediate handover is never missed.
                let acquired_stream = match ouro_runtime::time::timeout(
                    call_timeout,
                    MessageStream::for_match_rule(acquired_rule, &conn, Some(STREAM_MAX_QUEUED)),
                )
                .await
                {
                    Ok(Ok(s)) => s,
                    Ok(Err(err)) => {
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, "ipc", bus_label, Some(DBUS_IFACE)));
                    }
                    Err(_elapsed) => return Err(IpcError::Timeout { what: "ipc" }),
                };

                let lost_stream = match ouro_runtime::time::timeout(
                    call_timeout,
                    MessageStream::for_match_rule(lost_rule, &conn, Some(STREAM_MAX_QUEUED)),
                )
                .await
                {
                    Ok(Ok(s)) => s,
                    Ok(Err(err)) => {
                        acquired_stream.async_drop().await;
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, "ipc", bus_label, Some(DBUS_IFACE)));
                    }
                    Err(_elapsed) => {
                        acquired_stream.async_drop().await;
                        return Err(IpcError::Timeout { what: "ipc" });
                    }
                };

                let spec = CallSpec {
                    dest: DBUS_DEST,
                    path: DBUS_PATH,
                    iface: DBUS_IFACE,
                    method: "RequestName",
                    flags: MethodFlags::NO_AUTO_START,
                    deadline: call_timeout,
                };
                let reply =
                    match call_uncached::<(&str, u32), u32>(&conn, &spec, &(&target_name, flags))
                        .await
                    {
                        Ok(code) => code,
                        Err(Err(())) => {
                            acquired_stream.async_drop().await;
                            lost_stream.async_drop().await;
                            return Err(IpcError::Timeout { what: "ipc" });
                        }
                        Err(Ok(err)) => {
                            acquired_stream.async_drop().await;
                            lost_stream.async_drop().await;
                            if is_connection_error(&err) {
                                invalidate_connection(&inner_clone, &conn).await;
                            }
                            return Err(map_zbus_error(&err, "ipc", bus_label, Some(DBUS_IFACE)));
                        }
                    };

                let initial_state = match reply {
                    REPLY_PRIMARY_OWNER | REPLY_ALREADY_OWNER => NameState::Owner,
                    REPLY_IN_QUEUE => NameState::InQueue,
                    REPLY_EXISTS => {
                        acquired_stream.async_drop().await;
                        lost_stream.async_drop().await;
                        return Err(IpcError::NameExists {
                            name: target_name,
                            trace: Trace::capture(),
                        });
                    }
                    _ => {
                        acquired_stream.async_drop().await;
                        lost_stream.async_drop().await;
                        return Err(IpcError::BadReply {
                            what: "ipc",
                            trace: Trace::capture(),
                        });
                    }
                };

                tracing::info!(
                    target: "ouro_ipc",
                    name = %target_name,
                    state = ?initial_state,
                    "D-Bus name requested"
                );

                let state = Arc::new(AtomicU8::new(encode_name_state(initial_state)));
                let sub = spawn_subscription(
                    &inner_clone,
                    SpawnSubSpec {
                        conn: conn.clone(),
                        // Never re-register NameAcquired/NameLost on a reconnected connection:
                        // ownership is bound to this connection and a new NameGuard will own
                        // its own rules after reconnect.
                        rules: Vec::new(),
                        streams: vec![acquired_stream, lost_stream],
                        sender_filter: SenderFilter::BusDaemon,
                        mode: SubMode::NameGuard {
                            name: target_name.clone(),
                            state: Arc::clone(&state),
                        },
                        capacity,
                        what: "ipc",
                        watched_name: None,
                    },
                );

                Ok(NameGuard {
                    name: target_name,
                    state,
                    conn,
                    sub,
                    inner: inner_clone,
                })
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, "ipc"))?
}
