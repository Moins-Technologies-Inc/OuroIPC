//! Process-wide D-Bus connection facade ([`Bus`], [`BusKind`], [`Activation`]).

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use ouro_runtime::error::Trace;
use ouro_runtime::time::timeout;
use tokio::sync::Mutex;
use zbus::OwnedVariant;
use zbus::proxy::MethodFlags;

use crate::conn::{
    BusInner, CallSpec, DBUS_DEST, DBUS_IFACE, DBUS_PATH, OwnedBody, PROPS_IFACE, call_uncached,
    check_reentrancy, get_or_connect, invalidate_connection, name_has_owner_once,
};
use crate::debug::{Debug1, serve_debug_impl};
use crate::error::{is_connection_error, map_run_error, map_zbus_error};
use crate::name::{NameGuard, NameMode, own_name_impl};
use crate::r19::{check_client_guards, check_r19_start_service, check_r19_with};
use crate::serve::{Served, Version, serve_impl};
use crate::sub::{Match, SubOpts, Subscription, subscribe_impl, watch_name_impl, watch_props_impl};
use crate::target::{validate_bus_name, validate_member};
use crate::{BusLabel, CallOpts, IpcConfig, IpcError, ServiceUnknownReason, Target};

/// Property map returned by [`Bus::get_all`].
///
/// ```
/// use ouro_ipc::Props;
///
/// let props = Props::new();
/// assert!(props.is_empty());
/// ```
pub type Props = HashMap<String, OwnedVariant>;

/// Ouro-owned well-known names permitted for [`Activation::AllowListed`] activation (R7).
///
/// ```
/// use ouro_ipc::ACTIVATABLE;
///
/// assert!(ACTIVATABLE.contains(&"tech.moins.Ouro.Privileged"));
/// ```
pub const ACTIVATABLE: &[&str] = &["tech.moins.Ouro.Privileged"];

/// Bus target selector.
///
/// ```
/// use ouro_ipc::BusKind;
///
/// let kind = BusKind::Address("unix:path=/tmp/example.sock".into());
/// assert_ne!(kind, BusKind::Session);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusKind {
    /// System bus (`DBUS_SYSTEM_BUS_ADDRESS` or `/run/dbus/system_bus_socket`).
    System,
    /// User session bus (`DBUS_SESSION_BUS_ADDRESS`).
    Session,
    /// Explicit D-Bus address (used by `ouro_test::TestBus` without env mutation).
    Address(String),
}

impl BusKind {
    pub(crate) fn label(&self) -> BusLabel {
        match self {
            Self::System => BusLabel::System,
            Self::Session => BusLabel::Session,
            Self::Address(_) => BusLabel::Address,
        }
    }

    pub(crate) fn is_unsupported_address(&self) -> bool {
        match self {
            Self::Address(addr) => addr.starts_with("unixexec:") || addr.starts_with("ibus:"),
            Self::System | Self::Session => false,
        }
    }
}

/// Authorisation reason for explicit service activation via [`Bus::start_service`].
///
/// ```
/// use ouro_ipc::Activation;
///
/// assert_ne!(Activation::AllowListed, Activation::UserRequested);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activation {
    /// Name must appear in [`ACTIVATABLE`].
    AllowListed,
    /// Explicit user-initiated action (e.g. opening a page that needs a system daemon).
    UserRequested,
}

/// Shared, cheaply cloneable handle to one D-Bus connection per bus per process (R1).
///
/// ```no_run
/// use ouro_ipc::{Bus, BusKind, CallOpts, IpcConfig, Target};
///
/// let rt = ouro_runtime::init(ouro_runtime::AppInfo {
///     name: "ipc-doc",
///     version: "0.1.0",
///     kind: ouro_runtime::AppKind::Cli,
/// })?;
/// let ex = ouro_runtime::exec()?;
/// let bus = Bus::lazy(&ex, BusKind::Session, &IpcConfig::default());
/// let has_dbus = bus.name_has_owner("org.freedesktop.DBus")?;
/// assert!(has_dbus);
/// let _ = rt.shutdown();
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone)]
pub struct Bus {
    inner: Arc<BusInner>,
}

impl Bus {
    /// Create a lazy [`Bus`] that connects on first use without blocking or failing.
    ///
    /// ```
    /// use ouro_ipc::{Bus, BusKind, IpcConfig};
    ///
    /// let rt = ouro_runtime::init(ouro_runtime::AppInfo {
    ///     name: "ipc-lazy-doc",
    ///     version: "0.1.0",
    ///     kind: ouro_runtime::AppKind::Test,
    /// })?;
    /// let ex = ouro_runtime::exec()?;
    /// let bus = Bus::lazy(&ex, BusKind::Session, &IpcConfig::default());
    /// assert!(bus.unique_name().is_none());
    /// let _ = rt.shutdown();
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn lazy(ex: &ouro_runtime::Exec, kind: BusKind, cfg: &IpcConfig) -> Self {
        Self {
            inner: Arc::new(BusInner {
                exec: ex.clone(),
                kind,
                cfg: cfg.clone(),
                conn: Mutex::new(None),
                conn_gen: AtomicU64::new(0),
                unique_name: RwLock::new(None),
                unsupported_warned: AtomicBool::new(false),
                owner_cache: RwLock::new(HashMap::new()),
                watched_names: std::sync::Mutex::new(HashMap::new()),
                subs: std::sync::Mutex::new(HashMap::new()),
                next_sub_id: AtomicU64::new(1),
                meta_paths: std::sync::Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Eagerly connect to the target bus on `ex`.
    ///
    /// ```no_run
    /// use ouro_ipc::{Bus, BusKind, IpcConfig};
    ///
    /// # fn demo(ex: &ouro_runtime::Exec) -> Result<(), ouro_ipc::IpcError> {
    /// let bus = Bus::connect(ex, BusKind::Session, &IpcConfig::default())?;
    /// assert!(bus.unique_name().is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub fn connect(
        ex: &ouro_runtime::Exec,
        kind: BusKind,
        cfg: &IpcConfig,
    ) -> Result<Self, IpcError> {
        check_reentrancy("ipc")?;
        let bus = Self::lazy(ex, kind, cfg);
        let inner = Arc::clone(&bus.inner);
        let outer = Duration::from_millis(u64::from(*cfg.connect_timeout_ms()).saturating_add(250));
        let res = ex
            .run(
                async move { get_or_connect(&inner, "ipc", false).await },
                outer,
            )
            .map_err(|e| map_run_error(e, "ipc"))?;
        res.map(|_| bus)
    }

    /// Return the connection unique name if currently connected.
    #[must_use]
    pub fn unique_name(&self) -> Option<String> {
        self.inner
            .unique_name
            .read()
            .ok()
            .and_then(|guard| guard.clone())
    }

    pub(crate) fn exec(&self) -> &ouro_runtime::Exec {
        &self.inner.exec
    }

    pub(crate) fn config(&self) -> &IpcConfig {
        &self.inner.cfg
    }

    /// Invoke a D-Bus method synchronously with `NO_AUTO_START` and `opts` (never auto-retried, E15).
    ///
    /// ```no_run
    /// use ouro_ipc::{Bus, CallOpts, Target};
    ///
    /// # fn demo(bus: &Bus) -> Result<String, ouro_ipc::IpcError> {
    /// let target = Target {
    ///     dest: "org.freedesktop.DBus",
    ///     path: "/org/freedesktop/DBus",
    ///     iface: "org.freedesktop.DBus",
    ///     what: "dbus",
    /// };
    /// bus.call(&target, "GetId", &(), CallOpts::DEFAULT)
    /// # }
    /// ```
    pub fn call<B, R>(
        &self,
        to: &Target<'_>,
        method: &str,
        body: &B,
        opts: CallOpts,
    ) -> Result<R, IpcError>
    where
        B: serde::Serialize + zbus::Type + Sync,
        R: serde::de::DeserializeOwned + zbus::Type + Send + 'static,
    {
        let _span = ouro_runtime::perf_span!("ipc.call", what = to.what, member = method).entered();
        to.validate()?;
        validate_member(method, to.what)?;
        check_client_guards(
            to.dest,
            method,
            opts,
            to.what,
            false,
            ouro_runtime::on_async_worker(),
        )?;

        let bus_label = self.inner.kind.label();
        let owned_body = OwnedBody::from_body(body, to.what, bus_label)?;
        let flags = opts.method_flags();
        let call_timeout = opts.resolve_timeout(&self.inner.cfg);
        let outer_deadline = call_timeout.saturating_add(self.inner.connect_budget());

        let inner = Arc::clone(&self.inner);
        let dest = to.dest.to_owned();
        let path = to.path.to_owned();
        let iface = to.iface.to_owned();
        let member = method.to_owned();
        let what = to.what;

        self.inner
            .exec
            .run(
                async move {
                    let conn = get_or_connect(&inner, what, true).await?;
                    let spec = CallSpec {
                        dest: &dest,
                        path: &path,
                        iface: &iface,
                        method: &member,
                        flags,
                        deadline: call_timeout,
                    };
                    match call_uncached::<OwnedBody, R>(&conn, &spec, &owned_body).await {
                        Ok(val) => Ok(val),
                        Err(Err(())) => Err(IpcError::Timeout { what }),
                        Err(Ok(err)) => {
                            if is_connection_error(&err) {
                                invalidate_connection(&inner, &conn).await;
                            }
                            Err(map_zbus_error(&err, what, bus_label, Some(&iface)))
                        }
                    }
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, what))?
    }

    /// Query `org.freedesktop.DBus.NameHasOwner` with `NO_AUTO_START` (idempotent read, E15).
    ///
    /// When an active [`Bus::watch_name`] subscription is tracking `name`, serves the result
    /// directly from the `watch_name`-fed owner cache without a D-Bus round trip.
    pub fn name_has_owner(&self, name: &str) -> Result<bool, IpcError> {
        let _span =
            ouro_runtime::perf_span!("ipc.call", what = "dbus", member = "NameHasOwner").entered();
        validate_bus_name(name, "dbus")?;
        check_reentrancy("dbus")?;
        if let Ok(cache) = self.inner.owner_cache.read()
            && let Some(owner_opt) = cache.get(name)
        {
            return Ok(owner_opt.is_some());
        }

        let bus_label = self.inner.kind.label();
        let call_timeout = CallOpts::DEFAULT.resolve_timeout(&self.inner.cfg);
        let attempts = usize::from(*self.inner.cfg.read_retries()).saturating_add(1);
        let outer_deadline = call_timeout
            .saturating_mul(attempts as u32)
            .saturating_add(self.inner.connect_budget());

        let inner = Arc::clone(&self.inner);
        let target_name = name.to_owned();

        self.inner
            .exec
            .run(
                async move {
                    for attempt in 0..attempts {
                        let conn = get_or_connect(&inner, "dbus", true).await?;
                        match name_has_owner_once(&conn, &target_name, call_timeout).await {
                            Ok(has_owner) => return Ok(has_owner),
                            Err(Err(())) if attempt + 1 < attempts => continue,
                            Err(Err(())) => return Err(IpcError::Timeout { what: "dbus" }),
                            Err(Ok(err)) => {
                                let conn_err = is_connection_error(&err);
                                if conn_err {
                                    invalidate_connection(&inner, &conn).await;
                                }
                                let mapped =
                                    map_zbus_error(&err, "dbus", bus_label, Some(DBUS_IFACE));
                                if (conn_err || matches!(mapped, IpcError::Timeout { .. }))
                                    && attempt + 1 < attempts
                                {
                                    continue;
                                }
                                return Err(mapped);
                            }
                        }
                    }
                    Err(IpcError::Timeout { what: "dbus" })
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, "dbus"))?
    }

    /// Read a single D-Bus property via `org.freedesktop.DBus.Properties.Get` (idempotent read, E15).
    pub fn get_prop<R>(&self, to: &Target<'_>, prop: &str) -> Result<R, IpcError>
    where
        R: TryFrom<OwnedVariant> + Send + 'static,
        <R as TryFrom<OwnedVariant>>::Error: Into<zbus::Error>,
    {
        let _span = ouro_runtime::perf_span!("ipc.call", what = to.what, member = prop).entered();
        to.validate()?;
        check_client_guards(
            to.dest,
            prop,
            CallOpts::DEFAULT,
            to.what,
            false,
            ouro_runtime::on_async_worker(),
        )?;

        let bus_label = self.inner.kind.label();
        let call_timeout = CallOpts::DEFAULT.resolve_timeout(&self.inner.cfg);
        let attempts = usize::from(*self.inner.cfg.read_retries()).saturating_add(1);
        let outer_deadline = call_timeout
            .saturating_mul(attempts as u32)
            .saturating_add(self.inner.connect_budget());

        let inner = Arc::clone(&self.inner);
        let dest = to.dest.to_owned();
        let path = to.path.to_owned();
        let iface = to.iface.to_owned();
        let prop_name = prop.to_owned();
        let what = to.what;

        let variant: OwnedVariant = self
            .inner
            .exec
            .run(
                async move {
                    let spec = CallSpec {
                        dest: &dest,
                        path: &path,
                        iface: PROPS_IFACE,
                        method: "Get",
                        flags: MethodFlags::NO_AUTO_START,
                        deadline: call_timeout,
                    };
                    for attempt in 0..attempts {
                        let conn = get_or_connect(&inner, what, true).await?;
                        match call_uncached::<(&str, &str), OwnedVariant>(
                            &conn,
                            &spec,
                            &(&iface, &prop_name),
                        )
                        .await
                        {
                            Ok(val) => return Ok(val),
                            Err(Err(())) if attempt + 1 < attempts => continue,
                            Err(Err(())) => return Err(IpcError::Timeout { what }),
                            Err(Ok(err)) => {
                                let conn_err = is_connection_error(&err);
                                if conn_err {
                                    invalidate_connection(&inner, &conn).await;
                                }
                                let mapped = map_zbus_error(&err, what, bus_label, Some(&iface));
                                if (conn_err || matches!(mapped, IpcError::Timeout { .. }))
                                    && attempt + 1 < attempts
                                {
                                    continue;
                                }
                                return Err(mapped);
                            }
                        }
                    }
                    Err(IpcError::Timeout { what })
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, what))??;

        R::try_from(variant).map_err(|e| {
            let zerr: zbus::Error = e.into();
            map_zbus_error(&zerr, what, bus_label, Some(to.iface))
        })
    }

    /// Read all properties of `to.iface` via `Properties.GetAll` after checking `NameHasOwner` (R7, E15).
    pub fn get_all(&self, to: &Target<'_>) -> Result<Props, IpcError> {
        let _span =
            ouro_runtime::perf_span!("ipc.call", what = to.what, member = "GetAll").entered();
        to.validate()?;
        check_client_guards(
            to.dest,
            "GetAll",
            CallOpts::DEFAULT,
            to.what,
            false,
            ouro_runtime::on_async_worker(),
        )?;

        let bus_label = self.inner.kind.label();
        let call_timeout = CallOpts::DEFAULT.resolve_timeout(&self.inner.cfg);
        let attempts = usize::from(*self.inner.cfg.read_retries()).saturating_add(1);
        let outer_deadline = call_timeout
            .saturating_mul((attempts as u32).saturating_mul(2))
            .saturating_add(self.inner.connect_budget());

        let inner = Arc::clone(&self.inner);
        let dest = to.dest.to_owned();
        let path = to.path.to_owned();
        let iface = to.iface.to_owned();
        let check_owner = !to.is_unique_name();
        let what = to.what;

        self.inner
            .exec
            .run(
                async move {
                    let spec = CallSpec {
                        dest: &dest,
                        path: &path,
                        iface: PROPS_IFACE,
                        method: "GetAll",
                        flags: MethodFlags::NO_AUTO_START,
                        deadline: call_timeout,
                    };
                    for attempt in 0..attempts {
                        let conn = get_or_connect(&inner, what, true).await?;
                        if check_owner {
                            match name_has_owner_once(&conn, &dest, call_timeout).await {
                                Ok(true) => {}
                                Ok(false) => {
                                    return Err(IpcError::ServiceUnknown {
                                        what,
                                        reason: ServiceUnknownReason::NotRunning,
                                    });
                                }
                                Err(Err(())) if attempt + 1 < attempts => continue,
                                Err(Err(())) => return Err(IpcError::Timeout { what }),
                                Err(Ok(err)) => {
                                    let conn_err = is_connection_error(&err);
                                    if conn_err {
                                        invalidate_connection(&inner, &conn).await;
                                    }
                                    let mapped =
                                        map_zbus_error(&err, what, bus_label, Some(DBUS_IFACE));
                                    if (conn_err || matches!(mapped, IpcError::Timeout { .. }))
                                        && attempt + 1 < attempts
                                    {
                                        continue;
                                    }
                                    return Err(mapped);
                                }
                            }
                        }

                        match call_uncached::<(&str,), Props>(&conn, &spec, &(&iface,)).await {
                            Ok(props) => return Ok(props),
                            Err(Err(())) if attempt + 1 < attempts => continue,
                            Err(Err(())) => return Err(IpcError::Timeout { what }),
                            Err(Ok(err)) => {
                                let conn_err = is_connection_error(&err);
                                if conn_err {
                                    invalidate_connection(&inner, &conn).await;
                                }
                                let mapped = map_zbus_error(&err, what, bus_label, Some(&iface));
                                if (conn_err || matches!(mapped, IpcError::Timeout { .. }))
                                    && attempt + 1 < attempts
                                {
                                    continue;
                                }
                                return Err(mapped);
                            }
                        }
                    }
                    Err(IpcError::Timeout { what })
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, what))?
    }

    /// Write a single D-Bus property via `Properties.Set` (never auto-retried, E15).
    pub fn set_prop<V: Into<zbus::Variant<'static>>>(
        &self,
        to: &Target<'_>,
        prop: &str,
        value: V,
        opts: CallOpts,
    ) -> Result<(), IpcError> {
        let _span = ouro_runtime::perf_span!("ipc.call", what = to.what, member = prop).entered();
        to.validate()?;
        check_client_guards(
            to.dest,
            prop,
            opts,
            to.what,
            true,
            ouro_runtime::on_async_worker(),
        )?;

        let bus_label = self.inner.kind.label();
        let flags = opts.method_flags();
        let call_timeout = opts.resolve_timeout(&self.inner.cfg);
        let outer_deadline = call_timeout.saturating_add(self.inner.connect_budget());
        let owned_val = value
            .into()
            .try_into_owned()
            .map_err(|e| map_zbus_error(&e, to.what, bus_label, Some(to.iface)))?;

        let inner = Arc::clone(&self.inner);
        let dest = to.dest.to_owned();
        let path = to.path.to_owned();
        let iface = to.iface.to_owned();
        let prop_name = prop.to_owned();
        let what = to.what;

        self.inner
            .exec
            .run(
                async move {
                    let conn = get_or_connect(&inner, what, true).await?;
                    let spec = CallSpec {
                        dest: &dest,
                        path: &path,
                        iface: PROPS_IFACE,
                        method: "Set",
                        flags,
                        deadline: call_timeout,
                    };
                    match call_uncached::<(&str, &str, &OwnedVariant), ()>(
                        &conn,
                        &spec,
                        &(&iface, &prop_name, &owned_val),
                    )
                    .await
                    {
                        Ok(()) => Ok(()),
                        Err(Err(())) => Err(IpcError::Timeout { what }),
                        Err(Ok(err)) => {
                            if is_connection_error(&err) {
                                invalidate_connection(&inner, &conn).await;
                            }
                            Err(map_zbus_error(&err, what, bus_label, Some(&iface)))
                        }
                    }
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, what))?
    }

    /// Subscribe to D-Bus signals matching `rule` using a coalescing queue (R11).
    ///
    /// Dropping the returned [`Subscription`] removes the D-Bus match rule (`RemoveMatch`).
    pub fn subscribe(&self, rule: Match<'_>, opts: SubOpts) -> Result<Subscription, IpcError> {
        subscribe_impl(&self.inner, rule, opts)
    }

    /// Subscribe to `PropertiesChanged` signals for `to` (coalesced per property, R11).
    ///
    /// Checks `NameHasOwner` first for well-known names and never activates the target (R7).
    pub fn watch_props(&self, to: &Target<'_>) -> Result<Subscription, IpcError> {
        watch_props_impl(&self.inner, to)
    }

    /// Watch `NameOwnerChanged` for well-known `name` and keep the internal owner cache updated.
    pub fn watch_name(&self, name: &str) -> Result<Subscription, IpcError> {
        watch_name_impl(&self.inner, name)
    }

    /// Request ownership of well-known `name` in `mode` (R14).
    ///
    /// Subscribes to `NameAcquired` and `NameLost` (`arg0 = name`) **before** calling
    /// `RequestName` so an immediate grant or handover is never missed.
    pub fn own_name(&self, name: &str, mode: NameMode) -> Result<NameGuard, IpcError> {
        own_name_impl(&self.inner, name, mode)
    }

    /// Export `iface` at `path` and automatically export `tech.moins.Ouro.Meta1` on `path`.
    pub fn serve<I: zbus::object_server::Interface>(
        &self,
        path: &str,
        iface: I,
        version: Version,
    ) -> Result<Served, IpcError> {
        serve_impl(&self.inner, path, iface, version)
    }

    /// Export `tech.moins.Ouro.Debug1` at `/tech/moins/Ouro/Debug` (session bus only).
    pub fn serve_debug(&self, debug: Debug1) -> Result<Served, IpcError> {
        serve_debug_impl(&self.inner, debug)
    }

    /// Escape hatch running an async closure with the underlying [`zbus::Connection`] under `opts.timeout`.
    ///
    /// Third-party generated proxies built inside `f` must use `CacheProperties::No`; their calls
    /// carry zbus default flags, so third-party proxies are allowed here only towards
    /// `org.freedesktop.PolicyKit1` (R7 exception).
    pub fn with<R, Fut>(
        &self,
        opts: CallOpts,
        f: impl FnOnce(zbus::Connection) -> Fut + Send + 'static,
    ) -> Result<R, IpcError>
    where
        Fut: Future<Output = zbus::Result<R>> + Send + 'static,
        R: Send + 'static,
    {
        check_r19_with("ipc")?;
        check_reentrancy("ipc")?;
        let bus_label = self.inner.kind.label();
        let call_timeout = opts.resolve_timeout(&self.inner.cfg);
        let outer_deadline = call_timeout.saturating_add(self.inner.connect_budget());
        let inner = Arc::clone(&self.inner);

        self.inner
            .exec
            .run(
                async move {
                    let conn = get_or_connect(&inner, "ipc", true).await?;
                    match timeout(call_timeout, f(conn.clone())).await {
                        Ok(Ok(val)) => Ok(val),
                        Ok(Err(err)) => {
                            if is_connection_error(&err) {
                                invalidate_connection(&inner, &conn).await;
                            }
                            Err(map_zbus_error(&err, "ipc", bus_label, None))
                        }
                        Err(_elapsed) => Err(IpcError::Timeout { what: "ipc" }),
                    }
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, "ipc"))?
    }

    /// Explicitly activate `name` via `org.freedesktop.DBus.StartServiceByName` (R7).
    ///
    /// Only names in [`ACTIVATABLE`] (with [`Activation::AllowListed`]) or calls with
    /// [`Activation::UserRequested`] are permitted.
    ///
    /// ```no_run
    /// use ouro_ipc::{Activation, Bus};
    ///
    /// # fn demo(bus: &Bus) -> Result<(), ouro_ipc::IpcError> {
    /// bus.start_service("tech.moins.Ouro.Privileged", Activation::AllowListed, "privileged")
    /// # }
    /// ```
    pub fn start_service(
        &self,
        name: &str,
        why: Activation,
        what: &'static str,
    ) -> Result<(), IpcError> {
        validate_bus_name(name, what)?;
        check_r19_start_service(name, what)?;
        let allowed = match why {
            Activation::AllowListed => ACTIVATABLE.contains(&name),
            Activation::UserRequested => true,
        };
        if !allowed {
            let trace = Trace::capture();
            tracing::error!(
                target: "ouro_ipc",
                what,
                name,
                "explicit D-Bus service activation refused (R7)"
            );
            return Err(IpcError::ActivationRefused {
                what,
                name: name.to_owned(),
                trace,
            });
        }
        check_reentrancy(what)?;

        tracing::info!(
            target: "ouro_ipc",
            what,
            name,
            activation = ?why,
            "explicitly activating D-Bus service"
        );

        let bus_label = self.inner.kind.label();
        let call_timeout = CallOpts::DEFAULT.resolve_timeout(&self.inner.cfg);
        let outer_deadline = call_timeout.saturating_add(self.inner.connect_budget());
        let inner = Arc::clone(&self.inner);
        let target_name = name.to_owned();

        self.inner
            .exec
            .run(
                async move {
                    let conn = get_or_connect(&inner, what, true).await?;
                    let spec = CallSpec {
                        dest: DBUS_DEST,
                        path: DBUS_PATH,
                        iface: DBUS_IFACE,
                        method: "StartServiceByName",
                        flags: MethodFlags::empty(),
                        deadline: call_timeout,
                    };
                    match call_uncached::<(&str, u32), u32>(&conn, &spec, &(&target_name, 0u32))
                        .await
                    {
                        Ok(_reply_code) => Ok(()),
                        Err(Err(())) => Err(IpcError::Timeout { what }),
                        Err(Ok(err)) => {
                            if is_connection_error(&err) {
                                invalidate_connection(&inner, &conn).await;
                            }
                            Err(map_zbus_error(&err, what, bus_label, Some(DBUS_IFACE)))
                        }
                    }
                },
                outer_deadline,
            )
            .map_err(|e| map_run_error(e, what))?
    }
}
