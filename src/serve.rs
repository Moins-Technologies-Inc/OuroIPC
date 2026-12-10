//! Service helpers: [`Version`], automatic `tech.moins.Ouro.Meta1`, [`Served`], [`BusyGuard`],
//! and [`BusyHandle`] (CORE-007 acceptances 10, 14).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use ouro_runtime::error::Trace;
use zbus::ObjectPath;
use zbus::interface;
use zbus::names::InterfaceName;
use zbus::object_server::Interface;

use crate::conn::{BusInner, check_reentrancy, get_or_connect_with_id};
use crate::debug::{DEBUG1_IFACE, DEBUG1_PATH};
use crate::error::{map_run_error, map_zbus_error};
use crate::{BusKind, CallOpts, IpcError};

/// D-Bus interface name for the automatic metadata interface exported on every served path.
pub const META1_IFACE: &str = "tech.moins.Ouro.Meta1";

/// Wire representation of `tech.moins.Ouro.Meta1.Versions` (`a{s(qqas)}`).
pub type MetaVersions = HashMap<String, (u16, u16, Vec<String>)>;

pub(crate) type PathVersionsMap = Arc<RwLock<BTreeMap<String, (u16, u16, Vec<String>)>>>;

/// Declared version and feature list for a served Ouro D-Bus interface.
///
/// ```
/// use ouro_ipc::Version;
///
/// let v1 = Version::new(1, 0, &[]);
/// let v1_2 = Version::new(1, 2, &["streaming"]);
/// assert!(v1_2.is_compatible(&v1));
/// assert!(v1_2.supports_feature("streaming"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Version {
    /// Major interface version (breaking changes require a new interface name).
    pub major: u16,
    /// Minor interface version (strictly additive within a major).
    pub minor: u16,
    /// Optional feature flags advertised via `Meta1.Versions`.
    pub features: &'static [&'static str],
}

impl Version {
    /// Construct a [`Version`].
    #[must_use]
    pub const fn new(major: u16, minor: u16, features: &'static [&'static str]) -> Self {
        Self {
            major,
            minor,
            features,
        }
    }

    /// Return `true` if `feature` is advertised by this version.
    #[must_use]
    pub fn supports_feature(&self, feature: &str) -> bool {
        self.features.contains(&feature)
    }

    /// Return `true` if `self` satisfies `required` (same major, `self.minor >= required.minor`,
    /// and all required features present).
    #[must_use]
    pub fn is_compatible(&self, required: &Self) -> bool {
        self.major == required.major
            && self.minor >= required.minor
            && required.features.iter().all(|f| self.features.contains(f))
    }

    /// Pick the highest common major version supported by both `ours` and `theirs`
    /// (`(major, minor)` pairs where `their_minor >= our_minor`).
    ///
    /// ```
    /// use ouro_ipc::Version;
    ///
    /// let v1 = Version::new(1, 0, &[]);
    /// let v2 = Version::new(2, 0, &[]);
    /// assert_eq!(Version::negotiate_highest(&[v1, v2], &[(1, 4), (2, 0)]), Some(&v2));
    /// assert_eq!(Version::negotiate_highest(&[v1, v2], &[(1, 4)]), Some(&v1));
    /// ```
    #[must_use]
    pub fn negotiate_highest<'a>(ours: &'a [Self], theirs: &[(u16, u16)]) -> Option<&'a Self> {
        ours.iter()
            .filter(|v| {
                theirs
                    .iter()
                    .any(|&(maj, min)| maj == v.major && min >= v.minor)
            })
            .max_by_key(|v| (v.major, v.minor))
    }

    /// Negotiate the highest common major interface name from a `Meta1.Versions` map.
    ///
    /// Matches entries named `format!("{iface_prefix}{major}")` for each `major` in
    /// `client_majors` and returns `(interface_name, major, minor)` for the highest match.
    ///
    /// ```
    /// use std::collections::HashMap;
    /// use ouro_ipc::Version;
    ///
    /// let mut meta = HashMap::new();
    /// meta.insert("tech.moins.Ouro.App1".to_owned(), (1, 2, vec![]));
    /// meta.insert("tech.moins.Ouro.App2".to_owned(), (2, 0, vec![]));
    /// assert_eq!(
    ///     Version::negotiate_meta(&meta, "tech.moins.Ouro.App", &[1, 2]),
    ///     Some(("tech.moins.Ouro.App2".to_owned(), 2, 0))
    /// );
    /// ```
    #[must_use]
    pub fn negotiate_meta(
        meta: &MetaVersions,
        iface_prefix: &str,
        client_majors: &[u16],
    ) -> Option<(String, u16, u16)> {
        client_majors
            .iter()
            .copied()
            .filter_map(|major| {
                let candidate = format!("{iface_prefix}{major}");
                let &(srv_major, srv_minor, _) = meta.get(&candidate)?;
                (srv_major == major).then_some((candidate, srv_major, srv_minor))
            })
            .max_by_key(|&(_, major, minor)| (major, minor))
    }
}

/// Automatic `tech.moins.Ouro.Meta1` interface exported alongside every served Ouro object.
struct Meta1 {
    versions: PathVersionsMap,
}

#[interface(name = "tech.moins.Ouro.Meta1")]
impl Meta1 {
    #[zbus(property)]
    fn versions(&self) -> MetaVersions {
        self.versions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// RAII guard marking a served interface as busy (inhibiting idle exit while a worker job runs).
///
/// Created by [`Served::busy`] or [`BusyHandle::busy`].
#[derive(Debug)]
pub struct BusyGuard {
    count: Arc<AtomicUsize>,
}

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::Release);
    }
}

/// Cloneable handle to a [`Served`] interface's busy counter for use inside `async fn` methods.
///
/// ```
/// use ouro_ipc::BusyHandle;
///
/// let handle = BusyHandle::new();
/// assert!(!handle.is_busy());
/// let guard = handle.busy();
/// assert!(handle.is_busy());
/// drop(guard);
/// assert!(!handle.is_busy());
/// ```
#[derive(Debug, Clone)]
pub struct BusyHandle {
    count: Arc<AtomicUsize>,
}

impl Default for BusyHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl BusyHandle {
    /// Create a standalone [`BusyHandle`] initialized to zero active guards.
    #[must_use]
    pub fn new() -> Self {
        Self {
            count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Acquire a [`BusyGuard`] that keeps [`Self::is_busy`] `true` until dropped.
    #[must_use]
    pub fn busy(&self) -> BusyGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        BusyGuard {
            count: Arc::clone(&self.count),
        }
    }

    /// Return `true` while at least one [`BusyGuard`] is alive.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.count.load(Ordering::Acquire) > 0
    }
}

/// RAII handle for an interface exported on a [`crate::Bus`] via [`crate::Bus::serve`].
///
/// Dropping `Served` removes the interface from the D-Bus object server and removes its entry
/// from `tech.moins.Ouro.Meta1` on that path (removing `Meta1` itself once no other interfaces
/// remain on the path).
pub struct Served {
    path: String,
    iface_name: InterfaceName<'static>,
    busy: BusyHandle,
    conn_id: u64,
    conn: zbus::Connection,
    inner: Arc<BusInner>,
}

impl std::fmt::Debug for Served {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Served")
            .field("path", &self.path)
            .field("interface", &self.iface_name.as_str())
            .field("busy", &self.is_busy())
            .finish_non_exhaustive()
    }
}

impl Served {
    /// Acquire a [`BusyGuard`] inhibiting idle exit while background work runs.
    #[must_use]
    pub fn busy(&self) -> BusyGuard {
        self.busy.busy()
    }

    /// Return `true` if any [`BusyGuard`] is currently held for this served interface.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.busy.is_busy()
    }

    /// Clone the [`BusyHandle`] so `async fn` interface methods can call [`BusyHandle::busy`].
    #[must_use]
    pub fn busy_handle(&self) -> BusyHandle {
        self.busy.clone()
    }

    /// Object path where this interface is exported.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// D-Bus interface name exported by this handle.
    #[must_use]
    pub fn interface(&self) -> &str {
        self.iface_name.as_str()
    }

    pub(crate) fn connection(&self) -> &zbus::Connection {
        &self.conn
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let key = (self.conn_id, self.path.clone());
        let remove_meta = {
            let mut map_guard = self
                .inner
                .meta_paths
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(versions) = map_guard.get(&key) {
                let mut v = versions
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                v.remove(self.iface_name.as_str());
                let only_meta_left = v.len() <= 1 && v.contains_key(META1_IFACE);
                if only_meta_left {
                    drop(v);
                    map_guard.remove(&key);
                    true
                } else {
                    false
                }
            } else {
                false
            }
        };

        if self.conn.is_closed() {
            return;
        }
        let conn = self.conn.clone();
        let path = self.path.clone();
        let iface_name = self.iface_name.clone();
        let remove_fut = async move {
            let server = conn.object_server();
            if let Err(err) = server.remove_named(path.as_str(), iface_name.clone()).await {
                tracing::debug!(
                    target: "ouro_ipc",
                    path = %path,
                    iface = %iface_name,
                    error = %err,
                    "object_server.remove_named during Served drop did not complete"
                );
            }
            if remove_meta
                && let Ok(meta_iface) = InterfaceName::try_from(META1_IFACE)
                && let Err(err) = server
                    .remove_named(path.as_str(), meta_iface.to_owned())
                    .await
            {
                tracing::debug!(
                    target: "ouro_ipc",
                    path = %path,
                    error = %err,
                    "Meta1 removal during Served drop did not complete"
                );
            }
        };

        if ouro_runtime::on_async_worker() {
            drop(self.inner.exec.async_spawn("ipc.serve.drop", remove_fut));
        } else if let Err(err) = self.inner.exec.run(remove_fut, Duration::from_millis(750)) {
            tracing::debug!(
                target: "ouro_ipc",
                path = %self.path,
                error = %err,
                "Served drop cleanup wait ended early"
            );
        }
    }
}

pub(crate) fn serve_impl<I: Interface>(
    inner: &Arc<BusInner>,
    path: &str,
    iface: I,
    version: Version,
) -> Result<Served, IpcError> {
    if ObjectPath::try_from(path).is_err() {
        return Err(IpcError::InvalidTarget {
            what: "serve",
            field: "path",
            trace: Trace::capture(),
        });
    }

    let iface_name = I::name();
    if iface_name.as_str() == META1_IFACE {
        return Err(IpcError::InvalidTarget {
            what: "serve",
            field: "iface",
            trace: Trace::capture(),
        });
    }
    if iface_name.as_str() == DEBUG1_IFACE
        && (matches!(inner.kind, BusKind::System)
            || !*inner.cfg.debug_interface()
            || path != DEBUG1_PATH)
    {
        return Err(IpcError::Denied {
            what: "debug",
            trace: Trace::capture(),
        });
    }

    check_reentrancy("serve")?;

    let iface_str = iface_name.as_str().to_owned();
    let path_owned = path.to_owned();
    let bus_label = inner.kind.label();
    let call_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    let outer_deadline = call_timeout.saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let features: Vec<String> = version.features.iter().map(|s| (*s).to_owned()).collect();
    let major = version.major;
    let minor = version.minor;

    let path_for_task = path_owned.clone();
    let (conn_id, conn) = inner
        .exec
        .run(
            async move {
                let (conn_id, conn) = get_or_connect_with_id(&inner_clone, "serve", true).await?;
                let key = (conn_id, path_for_task.clone());
                let (versions_map, need_meta_export) = {
                    let mut guard = inner_clone
                        .meta_paths
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(existing) = guard.get(&key) {
                        (Arc::clone(existing), false)
                    } else {
                        let mut initial = BTreeMap::new();
                        initial.insert(META1_IFACE.to_owned(), (1u16, 0u16, Vec::new()));
                        let arc = Arc::new(RwLock::new(initial));
                        guard.insert(key.clone(), Arc::clone(&arc));
                        (arc, true)
                    }
                };

                let server = conn.object_server();
                let mut meta_exported_here = false;
                if need_meta_export {
                    let meta = Meta1 {
                        versions: Arc::clone(&versions_map),
                    };
                    match server.at(path_for_task.as_str(), meta).await {
                        Ok(rejected) => {
                            meta_exported_here = rejected.is_none();
                        }
                        Err(err) => {
                            let mut guard = inner_clone
                                .meta_paths
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if guard
                                .get(&key)
                                .is_some_and(|e| Arc::ptr_eq(e, &versions_map))
                            {
                                guard.remove(&key);
                            }
                            return Err(map_zbus_error(
                                &err,
                                "serve",
                                bus_label,
                                Some(META1_IFACE),
                            ));
                        }
                    }
                }

                match server.at(path_for_task.as_str(), iface).await {
                    Ok(None) => {
                        let mut v = versions_map
                            .write()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        v.insert(iface_str, (major, minor, features));
                        Ok((conn_id, conn))
                    }
                    Ok(Some(_duplicate)) => {
                        rollback_meta(
                            &inner_clone,
                            server,
                            &key,
                            &versions_map,
                            meta_exported_here,
                        )
                        .await;
                        Err(IpcError::InvalidTarget {
                            what: "serve",
                            field: "iface",
                            trace: Trace::capture(),
                        })
                    }
                    Err(err) => {
                        rollback_meta(
                            &inner_clone,
                            server,
                            &key,
                            &versions_map,
                            meta_exported_here,
                        )
                        .await;
                        Err(map_zbus_error(
                            &err,
                            "serve",
                            bus_label,
                            Some(iface_str.as_str()),
                        ))
                    }
                }
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, "serve"))??;

    Ok(Served {
        path: path_owned,
        iface_name,
        busy: BusyHandle::new(),
        conn_id,
        conn,
        inner: Arc::clone(inner),
    })
}

async fn rollback_meta(
    inner: &BusInner,
    server: &zbus::ObjectServer,
    key: &(u64, String),
    versions_map: &PathVersionsMap,
    meta_exported_here: bool,
) {
    if !meta_exported_here {
        return;
    }
    if let Ok(meta_iface) = InterfaceName::try_from(META1_IFACE)
        && let Err(err) = server
            .remove_named(key.1.as_str(), meta_iface.to_owned())
            .await
    {
        tracing::debug!(
            target: "ouro_ipc",
            path = %key.1,
            error = %err,
            "Meta1 rollback removal did not complete"
        );
    }
    let mut guard = inner
        .meta_paths
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard.get(key).is_some_and(|e| Arc::ptr_eq(e, versions_map)) {
        guard.remove(key);
    }
}
