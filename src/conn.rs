//! Internal connection lifecycle, lazy reconnect, and uncached proxy call helpers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use ouro_runtime::error::Trace;
use ouro_runtime::time::{Instant, timeout};
use tokio::sync::Mutex;
use zbus::proxy::{CacheProperties, MethodFlags};
use zbus::wire::{DynamicDeserialize, NATIVE_ENDIAN, serialized};
use zbus::{DynamicType, OwnedStructure, Signature};

use crate::error::{is_fd_limit_zbus, map_zbus_error};
use crate::{BusKind, BusLabel, IpcConfig, IpcError};

pub(crate) const DBUS_DEST: &str = "org.freedesktop.DBus";
pub(crate) const DBUS_PATH: &str = "/org/freedesktop/DBus";
pub(crate) const DBUS_IFACE: &str = "org.freedesktop.DBus";
pub(crate) const PROPS_IFACE: &str = "org.freedesktop.DBus.Properties";

pub(crate) enum OwnedBody {
    Unit,
    Structure(OwnedStructure),
}

impl OwnedBody {
    pub(crate) fn from_body<B: serde::Serialize + zbus::Type>(
        body: &B,
        what: &'static str,
        bus: BusLabel,
    ) -> Result<Self, IpcError> {
        if *B::SIGNATURE == Signature::Unit {
            return Ok(Self::Unit);
        }
        let ctxt = serialized::Context::new(NATIVE_ENDIAN, 0);
        let data =
            zbus::wire::to_bytes(ctxt, body).map_err(|e| map_zbus_error(&e, what, bus, None))?;
        let target_sig = if matches!(B::SIGNATURE, Signature::Structure(_)) {
            B::SIGNATURE.clone()
        } else {
            Signature::structure([B::SIGNATURE.clone()])
        };
        let seed = OwnedStructure::deserializer_for_signature(&target_sig)
            .map_err(|e| map_zbus_error(&e, what, bus, None))?;
        let (structure, _) = data
            .deserialize_with_seed(seed)
            .map_err(|e| map_zbus_error(&e, what, bus, None))?;
        Ok(Self::Structure(structure))
    }
}

impl DynamicType for OwnedBody {
    fn signature(&self) -> Signature {
        match self {
            Self::Unit => Signature::Unit,
            Self::Structure(s) => s.signature(),
        }
    }
}

impl serde::Serialize for OwnedBody {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Unit => ().serialize(serializer),
            Self::Structure(s) => s.serialize(serializer),
        }
    }
}

pub(crate) struct BusInner {
    pub(crate) exec: ouro_runtime::Exec,
    pub(crate) kind: BusKind,
    pub(crate) cfg: IpcConfig,
    pub(crate) conn: Mutex<Option<zbus::Connection>>,
    pub(crate) conn_gen: AtomicU64,
    pub(crate) unique_name: RwLock<Option<String>>,
    pub(crate) unsupported_warned: AtomicBool,
    pub(crate) owner_cache: RwLock<HashMap<String, Option<String>>>,
    pub(crate) watched_names: std::sync::Mutex<HashMap<String, usize>>,
    pub(crate) subs: std::sync::Mutex<HashMap<u64, crate::sub::ActiveSub>>,
    pub(crate) next_sub_id: AtomicU64,
    pub(crate) meta_paths: std::sync::Mutex<HashMap<(u64, String), crate::serve::PathVersionsMap>>,
}

impl BusInner {
    pub(crate) fn connect_budget(&self) -> Duration {
        let backoff_ms: u64 = self
            .cfg
            .reconnect_backoff_ms()
            .iter()
            .map(|&m| u64::from(m))
            .sum();
        let attempts = self.cfg.reconnect_backoff_ms().len() as u64 + 1;
        let connect_ms = u64::from(*self.cfg.connect_timeout_ms()).saturating_mul(attempts);
        Duration::from_millis(backoff_ms.saturating_add(connect_ms).saturating_add(250))
    }
}

pub(crate) struct CallSpec<'a> {
    pub(crate) dest: &'a str,
    pub(crate) path: &'a str,
    pub(crate) iface: &'a str,
    pub(crate) method: &'a str,
    pub(crate) flags: MethodFlags,
    pub(crate) deadline: Duration,
}

async fn build_connection(kind: &BusKind) -> zbus::Result<zbus::Connection> {
    match kind {
        BusKind::System => zbus::connection::Builder::system().build().await,
        BusKind::Session => zbus::connection::Builder::session().build().await,
        BusKind::Address(addr) => {
            zbus::connection::Builder::address(addr.as_str())
                .build()
                .await
        }
    }
}

fn clear_meta_paths(inner: &BusInner) {
    let mut guard = inner
        .meta_paths
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.clear();
}

fn store_connection(
    slot: &mut Option<zbus::Connection>,
    inner: &BusInner,
    conn: &zbus::Connection,
    bus_label: BusLabel,
) -> u64 {
    let conn_id = inner
        .conn_gen
        .fetch_add(1, Ordering::AcqRel)
        .wrapping_add(1);
    let uname = conn.unique_name().map(ToString::to_string);
    tracing::info!(
        target: "ouro_ipc",
        bus = ?bus_label,
        unique_name = uname.as_deref().unwrap_or(""),
        "D-Bus connected"
    );
    if let Ok(mut name_guard) = inner.unique_name.write() {
        *name_guard = uname;
    }
    clear_meta_paths(inner);
    *slot = Some(conn.clone());
    conn_id
}

pub(crate) async fn get_or_connect(
    inner: &Arc<BusInner>,
    what: &'static str,
    allow_backoff: bool,
) -> Result<zbus::Connection, IpcError> {
    get_or_connect_with_id(inner, what, allow_backoff)
        .await
        .map(|(_, conn)| conn)
}

pub(crate) async fn get_or_connect_with_id(
    inner: &Arc<BusInner>,
    what: &'static str,
    allow_backoff: bool,
) -> Result<(u64, zbus::Connection), IpcError> {
    let bus_label = inner.kind.label();
    if inner.kind.is_unsupported_address() {
        if !inner.unsupported_warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(target: "ouro_ipc", bus = ?bus_label, "unsupported D-Bus address transport");
        }
        return Err(IpcError::Unavailable {
            what,
            bus: bus_label,
            trace: Trace::capture(),
        });
    }

    let mut guard = inner.conn.lock().await;
    if let Some(existing) = guard.as_ref() {
        if !existing.is_closed() {
            let conn_id = inner.conn_gen.load(Ordering::Acquire);
            return Ok((conn_id, existing.clone()));
        }
        *guard = None;
        if let Ok(mut name_slot) = inner.unique_name.write() {
            *name_slot = None;
        }
        if let Ok(mut cache) = inner.owner_cache.write() {
            cache.clear();
        }
        clear_meta_paths(inner);
    }

    let connect_timeout = Duration::from_millis(u64::from(*inner.cfg.connect_timeout_ms()));
    let started = Instant::now();

    let first_res = match timeout(connect_timeout, build_connection(&inner.kind)).await {
        Ok(Ok(conn)) => {
            let conn_id = store_connection(&mut guard, inner, &conn, bus_label);
            crate::sub::reestablish_subscriptions(inner, &conn).await;
            return Ok((conn_id, conn));
        }
        Ok(Err(err)) => {
            if is_fd_limit_zbus(&err) || !allow_backoff {
                return Err(map_zbus_error(&err, what, bus_label, None));
            }
            map_zbus_error(&err, what, bus_label, None)
        }
        Err(_elapsed) => {
            if !allow_backoff {
                return Err(IpcError::Unavailable {
                    what,
                    bus: bus_label,
                    trace: Trace::capture(),
                });
            }
            IpcError::Unavailable {
                what,
                bus: bus_label,
                trace: Trace::capture(),
            }
        }
    };

    let mut last_err = first_res;
    for (idx, &delay_ms) in inner.cfg.reconnect_backoff_ms().iter().enumerate() {
        let attempt = idx + 1;
        tracing::warn!(
            target: "ouro_ipc",
            bus = ?bus_label,
            attempt,
            elapsed_ms = started.elapsed().as_millis(),
            "reconnecting to D-Bus after failure"
        );
        inner
            .exec
            .sleep(Duration::from_millis(u64::from(delay_ms)))
            .await;
        match timeout(connect_timeout, build_connection(&inner.kind)).await {
            Ok(Ok(conn)) => {
                let conn_id = store_connection(&mut guard, inner, &conn, bus_label);
                crate::sub::reestablish_subscriptions(inner, &conn).await;
                return Ok((conn_id, conn));
            }
            Ok(Err(err)) => {
                if is_fd_limit_zbus(&err) {
                    return Err(map_zbus_error(&err, what, bus_label, None));
                }
                last_err = map_zbus_error(&err, what, bus_label, None);
            }
            Err(_elapsed) => {
                last_err = IpcError::Unavailable {
                    what,
                    bus: bus_label,
                    trace: Trace::capture(),
                };
            }
        }
    }

    tracing::warn!(
        target: "ouro_ipc",
        bus = ?bus_label,
        elapsed_ms = started.elapsed().as_millis(),
        "giving up D-Bus reconnect until next call"
    );
    Err(last_err)
}

pub(crate) async fn invalidate_connection(inner: &Arc<BusInner>, failed: &zbus::Connection) {
    let failed_name = failed.unique_name().map(ToString::to_string);
    let mut guard = inner.conn.lock().await;
    let should_clear = match guard.as_ref() {
        Some(current) => current.unique_name().map(ToString::to_string) == failed_name,
        None => false,
    };
    if should_clear {
        *guard = None;
        if let Ok(mut name_guard) = inner.unique_name.write() {
            *name_guard = None;
        }
        if let Ok(mut cache) = inner.owner_cache.write() {
            cache.clear();
        }
        clear_meta_paths(inner);
    }
}

pub(crate) async fn call_uncached<B, R>(
    conn: &zbus::Connection,
    spec: &CallSpec<'_>,
    body: &B,
) -> Result<R, Result<zbus::Error, ()>>
where
    B: serde::Serialize + DynamicType,
    R: for<'d> DynamicDeserialize<'d>,
{
    let fut = async {
        let proxy: zbus::Proxy<'_> = zbus::proxy::Builder::new(conn)
            .destination(spec.dest)
            .path(spec.path)
            .interface(spec.iface)
            .cache_properties(CacheProperties::No)
            .build()
            .await?;
        let reply: Option<R> = proxy.call_with_flags(spec.method, spec.flags, body).await?;
        reply.ok_or(zbus::Error::InvalidReply)
    };
    match timeout(spec.deadline, fut).await {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(err)) => Err(Ok(err)),
        Err(_elapsed) => Err(Err(())),
    }
}

pub(crate) async fn name_has_owner_once(
    conn: &zbus::Connection,
    name: &str,
    deadline: Duration,
) -> Result<bool, Result<zbus::Error, ()>> {
    let spec = CallSpec {
        dest: DBUS_DEST,
        path: DBUS_PATH,
        iface: DBUS_IFACE,
        method: "NameHasOwner",
        flags: MethodFlags::NO_AUTO_START,
        deadline,
    };
    call_uncached(conn, &spec, &(name,)).await
}

pub(crate) fn check_reentrancy(what: &'static str) -> Result<(), IpcError> {
    if ouro_runtime::on_async_worker() {
        let trace = Trace::capture();
        tracing::error!(
            target: "ouro_ipc",
            what,
            "reentrant blocking IPC call on async worker (R10)"
        );
        return Err(IpcError::Reentrant { what, trace });
    }
    Ok(())
}
