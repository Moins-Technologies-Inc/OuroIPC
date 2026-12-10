//! Session-bus runtime debugging interface (`tech.moins.Ouro.Debug1`; CORE-007 Slice 3).
//!
//! Exported only on the session bus (never `BusKind::System`) at `/tech/moins/Ouro/Debug`.
//! Every method enforces that the D-Bus caller's Unix UID matches the process's effective UID
//! via [`crate::caller_async`], failing closed when peer credentials are unavailable.

use std::sync::{Arc, RwLock};

use ouro_runtime::error::Trace;
use tracing::Instrument;
use zbus::interface;

use crate::caller::{Caller, caller_async};
use crate::conn::BusInner;
use crate::serve::serve_impl;
use crate::{BusKind, IpcError, Served, Version};

/// D-Bus interface name for runtime debugging controls.
pub const DEBUG1_IFACE: &str = "tech.moins.Ouro.Debug1";
/// D-Bus object path for [`DEBUG1_IFACE`].
pub const DEBUG1_PATH: &str = "/tech/moins/Ouro/Debug";

/// One timing summary row returned by `tech.moins.Ouro.Debug1.Timing` (`(sttt)`).
///
/// ```
/// use ouro_ipc::TimingRow;
///
/// let row = TimingRow {
///     name: "ipc.call".to_owned(),
///     count: 10,
///     total_ns: 50_000,
///     max_ns: 12_000,
/// };
/// assert_eq!(row.count, 10);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimingRow {
    /// Span name.
    pub name: String,
    /// Completed span interval count.
    pub count: u64,
    /// Cumulative active duration in nanoseconds.
    pub total_ns: u64,
    /// Maximum single active duration in nanoseconds.
    pub max_ns: u64,
}

type SetFilterFn = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;
type GetFilterFn = Arc<dyn Fn() -> String + Send + Sync>;
type TimingFn = Arc<dyn Fn() -> Vec<TimingRow> + Send + Sync>;

/// Backend callbacks powering [`Debug1`].
///
/// Consumers wire `set_log_filter` to `ouro_runtime::Runtime::set_debug_filter` and `timing` to
/// their `TimingLayer::snapshot()` provider (when `ouro-runtime/timing` is enabled).
pub struct DebugHooks {
    set_log_filter: SetFilterFn,
    log_filter: GetFilterFn,
    timing: TimingFn,
}

impl std::fmt::Debug for DebugHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DebugHooks").finish_non_exhaustive()
    }
}

impl DebugHooks {
    /// Construct custom [`DebugHooks`] backed by caller-supplied closures.
    ///
    /// ```
    /// use ouro_ipc::DebugHooks;
    ///
    /// let hooks = DebugHooks::new(
    ///     |_f| Ok(()),
    ///     || "info".to_owned(),
    ///     Vec::new,
    /// );
    /// let _ = hooks;
    /// ```
    #[must_use]
    pub fn new(
        set_log_filter: impl Fn(&str) -> Result<(), String> + Send + Sync + 'static,
        log_filter: impl Fn() -> String + Send + Sync + 'static,
        timing: impl Fn() -> Vec<TimingRow> + Send + Sync + 'static,
    ) -> Self {
        Self {
            set_log_filter: Arc::new(set_log_filter),
            log_filter: Arc::new(log_filter),
            timing: Arc::new(timing),
        }
    }

    /// Construct in-memory [`DebugHooks`] with an initial filter string and empty timing list.
    ///
    /// ```
    /// use ouro_ipc::DebugHooks;
    ///
    /// let hooks = DebugHooks::in_memory("info");
    /// let _ = hooks;
    /// ```
    #[must_use]
    pub fn in_memory(initial_filter: &str) -> Self {
        Self::with_timing(initial_filter, Vec::new)
    }

    /// Construct in-memory filter [`DebugHooks`] paired with a custom timing snapshot provider.
    ///
    /// ```
    /// use ouro_ipc::{DebugHooks, TimingRow};
    ///
    /// let hooks = DebugHooks::with_timing("warn", || vec![TimingRow {
    ///     name: "op".to_owned(),
    ///     count: 1,
    ///     total_ns: 100,
    ///     max_ns: 100,
    /// }]);
    /// let _ = hooks;
    /// ```
    #[must_use]
    pub fn with_timing(
        initial_filter: &str,
        timing: impl Fn() -> Vec<TimingRow> + Send + Sync + 'static,
    ) -> Self {
        let state = Arc::new(RwLock::new(initial_filter.to_owned()));
        let set_state = Arc::clone(&state);
        let get_state = Arc::clone(&state);
        Self::new(
            move |filter| {
                let mut guard = set_state
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *guard = filter.to_owned();
                Ok(())
            },
            move || {
                get_state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone()
            },
            timing,
        )
    }
}

/// D-Bus service implementing `tech.moins.Ouro.Debug1`.
///
/// ```
/// use ouro_ipc::{Debug1, DebugHooks};
///
/// let dbg = Debug1::new(DebugHooks::in_memory("info"), 65_536);
/// let _ = dbg;
/// ```
#[derive(Debug)]
pub struct Debug1 {
    expected_uid: u32,
    hooks: DebugHooks,
    max_arg_bytes: u32,
}

impl Debug1 {
    /// Create a [`Debug1`] service enforcing that callers match the current process effective UID.
    #[must_use]
    pub fn new(hooks: DebugHooks, max_arg_bytes: u32) -> Self {
        Self::with_expected_uid(rustix::process::geteuid().as_raw(), hooks, max_arg_bytes)
    }

    /// Create a [`Debug1`] service enforcing an explicit `expected_uid` (useful in tests).
    #[must_use]
    pub fn with_expected_uid(expected_uid: u32, hooks: DebugHooks, max_arg_bytes: u32) -> Self {
        Self {
            expected_uid,
            hooks,
            max_arg_bytes,
        }
    }

    async fn check_same_uid(
        &self,
        conn: &zbus::Connection,
        hdr: &zbus::message::Header<'_>,
        member: &'static str,
    ) -> zbus::fdo::Result<Caller> {
        let peer = caller_async(conn, hdr).await.map_err(|err| {
            tracing::warn!(
                target: "ouro_ipc",
                iface = DEBUG1_IFACE,
                member,
                error = %err,
                "Debug1 denied call: caller credentials unavailable"
            );
            zbus::fdo::Error::AccessDenied("caller credentials unavailable".to_owned())
        })?;
        if peer.uid != self.expected_uid {
            tracing::warn!(
                target: "ouro_ipc",
                iface = DEBUG1_IFACE,
                member,
                sender = %peer.unique_name,
                uid = peer.uid,
                "Debug1 denied call from different UID"
            );
            return Err(zbus::fdo::Error::AccessDenied(
                "Debug1 requires same UID".to_owned(),
            ));
        }
        Ok(peer)
    }
}

#[interface(name = "tech.moins.Ouro.Debug1")]
impl Debug1 {
    async fn set_log_filter(
        &self,
        #[zbus(connection)] conn: &zbus::Connection,
        #[zbus(header)] hdr: zbus::message::Header<'_>,
        filter: &str,
    ) -> zbus::fdo::Result<()> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "SetLogFilter");
        let peer = self
            .check_same_uid(conn, &hdr, "SetLogFilter")
            .instrument(span.clone())
            .await?;

        span.in_scope(|| {
            let cap = usize::try_from(self.max_arg_bytes).unwrap_or(65_536);
            let trimmed = filter.trim();
            if trimmed.is_empty() || filter.len() > cap {
                tracing::warn!(
                    target: "ouro_ipc",
                    iface = DEBUG1_IFACE,
                    member = "SetLogFilter",
                    sender = %peer.unique_name,
                    uid = peer.uid,
                    "Debug1 rejected empty or oversized log filter"
                );
                return Err(zbus::fdo::Error::InvalidArgs(
                    "invalid or oversized log filter".to_owned(),
                ));
            }
            (self.hooks.set_log_filter)(trimmed).map_err(|msg| {
                tracing::warn!(
                    target: "ouro_ipc",
                    iface = DEBUG1_IFACE,
                    member = "SetLogFilter",
                    sender = %peer.unique_name,
                    uid = peer.uid,
                    "Debug1 rejected invalid log filter directive"
                );
                zbus::fdo::Error::InvalidArgs(msg)
            })
        })
    }

    async fn timing(
        &self,
        #[zbus(connection)] conn: &zbus::Connection,
        #[zbus(header)] hdr: zbus::message::Header<'_>,
    ) -> zbus::fdo::Result<Vec<(String, u64, u64, u64)>> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "Timing");
        let _peer = self
            .check_same_uid(conn, &hdr, "Timing")
            .instrument(span.clone())
            .await?;
        Ok(span.in_scope(|| {
            (self.hooks.timing)()
                .into_iter()
                .map(|r| (r.name, r.count, r.total_ns, r.max_ns))
                .collect()
        }))
    }

    #[zbus(property)]
    async fn log_filter(
        &self,
        #[zbus(connection)] conn: &zbus::Connection,
        #[zbus(header)] hdr: Option<zbus::message::Header<'_>>,
    ) -> zbus::fdo::Result<String> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "LogFilter");
        let Some(hdr) = hdr else {
            tracing::warn!(
                target: "ouro_ipc",
                iface = DEBUG1_IFACE,
                member = "LogFilter",
                "Debug1 denied LogFilter property read: missing message header"
            );
            return Err(zbus::fdo::Error::AccessDenied(
                "caller credentials unavailable".to_owned(),
            ));
        };
        let _peer = self
            .check_same_uid(conn, &hdr, "LogFilter")
            .instrument(span.clone())
            .await?;
        Ok(span.in_scope(|| (self.hooks.log_filter)()))
    }
}

pub(crate) fn serve_debug_impl(inner: &Arc<BusInner>, debug: Debug1) -> Result<Served, IpcError> {
    if matches!(inner.kind, BusKind::System) || !*inner.cfg.debug_interface() {
        return Err(IpcError::Denied {
            what: "debug",
            trace: Trace::capture(),
        });
    }
    serve_impl(inner, DEBUG1_PATH, debug, Version::new(1, 0, &[]))
}
