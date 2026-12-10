//! Event-driven coalescing D-Bus subscriptions (`Subscription`, `Match`, `SubOpts`, `Event`;
//! CORE-007 acceptances 6, 7, 9, 18; R10, R11).

mod pump;
mod sender;
mod setup;

use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use ouro_runtime::RecvError;
use ouro_runtime::error::Trace;
use ouro_runtime::queue::{Coalescing, Item};
use tokio::sync::{Notify, mpsc, oneshot};
use zbus::names::{BusName, InterfaceName, MemberName, OwnedInterfaceName, OwnedUniqueName};
use zbus::{MatchRule, MessageStream, ObjectPath, OwnedMatchRule, OwnedObjectPath, OwnedVariant};

use crate::conn::BusInner;
use crate::name::NameEvent;
use crate::{BusLabel, IpcError};

pub(crate) use pump::{
    STREAM_MAX_QUEUED, SpawnSubSpec, reestablish_subscriptions, spawn_subscription,
};
pub(crate) use sender::SenderFilter;
pub(crate) use setup::{subscribe_impl, watch_name_impl, watch_props_impl};

/// D-Bus signal match rule builder for [`crate::Bus::subscribe`].
///
/// ```
/// use ouro_ipc::Match;
///
/// let rule = Match::signal()
///     .sender("org.freedesktop.portal.Desktop")
///     .interface("org.freedesktop.portal.Settings")
///     .member("SettingChanged")
///     .arg0("org.freedesktop.appearance");
/// assert_eq!(rule.member, Some("SettingChanged"));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Match<'a> {
    /// Optional sender bus name (well-known or unique).
    pub sender: Option<&'a str>,
    /// Optional exact object path.
    pub path: Option<&'a str>,
    /// Optional object path namespace prefix.
    pub path_namespace: Option<&'a str>,
    /// Optional interface name.
    pub interface: Option<&'a str>,
    /// Optional signal member name.
    pub member: Option<&'a str>,
    /// Optional first string argument (`arg0`).
    pub arg0: Option<&'a str>,
    /// Optional `arg0namespace` prefix.
    pub arg0namespace: Option<&'a str>,
}

impl<'a> Match<'a> {
    /// Create a signal match rule with all fields unset.
    #[must_use]
    pub const fn signal() -> Self {
        Self {
            sender: None,
            path: None,
            path_namespace: None,
            interface: None,
            member: None,
            arg0: None,
            arg0namespace: None,
        }
    }

    /// Filter by sender bus name.
    #[must_use]
    pub const fn sender(mut self, sender: &'a str) -> Self {
        self.sender = Some(sender);
        self
    }

    /// Filter by exact object path.
    #[must_use]
    pub const fn path(mut self, path: &'a str) -> Self {
        self.path = Some(path);
        self
    }

    /// Filter by object path namespace.
    #[must_use]
    pub const fn path_namespace(mut self, path_namespace: &'a str) -> Self {
        self.path_namespace = Some(path_namespace);
        self
    }

    /// Filter by interface name.
    #[must_use]
    pub const fn interface(mut self, interface: &'a str) -> Self {
        self.interface = Some(interface);
        self
    }

    /// Filter by signal member name.
    #[must_use]
    pub const fn member(mut self, member: &'a str) -> Self {
        self.member = Some(member);
        self
    }

    /// Filter by first string argument (`arg0`).
    #[must_use]
    pub const fn arg0(mut self, arg0: &'a str) -> Self {
        self.arg0 = Some(arg0);
        self
    }

    /// Filter by `arg0namespace`.
    #[must_use]
    pub const fn arg0namespace(mut self, arg0namespace: &'a str) -> Self {
        self.arg0namespace = Some(arg0namespace);
        self
    }

    pub(crate) fn to_owned_match_rule(
        self,
        what: &'static str,
    ) -> Result<OwnedMatchRule, IpcError> {
        let mut builder = MatchRule::builder().msg_type(zbus::message::Type::Signal);

        if let Some(sender) = self.sender {
            let name = BusName::try_from(sender).map_err(|err| {
                tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule sender");
                IpcError::InvalidTarget {
                    what,
                    field: "dest",
                    trace: Trace::capture(),
                }
            })?;
            builder = builder.sender(name);
        }
        if let Some(path) = self.path {
            let p = ObjectPath::try_from(path).map_err(|err| {
                tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule path");
                IpcError::InvalidTarget {
                    what,
                    field: "path",
                    trace: Trace::capture(),
                }
            })?;
            builder = builder.path(p);
        }
        if let Some(path_ns) = self.path_namespace {
            let p = ObjectPath::try_from(path_ns).map_err(|err| {
                tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule path_namespace");
                IpcError::InvalidTarget {
                    what,
                    field: "path",
                    trace: Trace::capture(),
                }
            })?;
            builder = builder.path_namespace(p);
        }
        if let Some(iface) = self.interface {
            let i = InterfaceName::try_from(iface).map_err(|err| {
                tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule interface");
                IpcError::InvalidTarget {
                    what,
                    field: "iface",
                    trace: Trace::capture(),
                }
            })?;
            builder = builder.interface(i);
        }
        if let Some(member) = self.member {
            let m = MemberName::try_from(member).map_err(|err| {
                tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule member");
                IpcError::InvalidTarget {
                    what,
                    field: "member",
                    trace: Trace::capture(),
                }
            })?;
            builder = builder.member(m);
        }
        if let Some(arg0) = self.arg0 {
            builder = builder.arg(0, arg0);
        }
        if let Some(arg0ns) = self.arg0namespace {
            builder = builder.arg0ns(arg0ns);
        }

        let rule = builder.build().map_err(|err| {
            tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid match rule");
            IpcError::InvalidTarget {
                what,
                field: "match_rule",
                trace: Trace::capture(),
            }
        })?;
        Ok(OwnedMatchRule::from(rule.into_owned()))
    }
}

/// Options for [`crate::Bus::subscribe`].
///
/// ```
/// use ouro_ipc::SubOpts;
///
/// let opts = SubOpts::default();
/// assert!(opts.queue_capacity.is_none());
/// assert_eq!(opts.what, "ipc");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubOpts {
    /// Override `ipc.subscription_queue` capacity (distinct coalescing keys).
    pub queue_capacity: Option<NonZeroUsize>,
    /// Static subsystem label for errors and tracing.
    pub what: &'static str,
}

impl Default for SubOpts {
    fn default() -> Self {
        Self {
            queue_capacity: None,
            what: "ipc",
        }
    }
}

/// Event delivered by a [`Subscription`].
///
/// ```
/// use ouro_ipc::Event;
///
/// let ev = Event::Reconnected;
/// assert!(matches!(ev, Event::Reconnected));
/// ```
#[derive(Debug)]
pub enum Event {
    /// Raw D-Bus signal message (never coalesced).
    Signal(zbus::message::Message),
    /// One property update from `PropertiesChanged`; `None` indicates invalidation.
    Prop {
        /// Object path that emitted the signal.
        path: OwnedObjectPath,
        /// Interface name whose property changed.
        iface: OwnedInterfaceName,
        /// Property name.
        prop: Box<str>,
        /// New property value, or `None` if listed in `invalidated_properties`.
        value: Option<OwnedVariant>,
    },
    /// Well-known name owner change from `org.freedesktop.DBus.NameOwnerChanged`.
    NameOwner {
        /// Well-known bus name.
        name: Box<str>,
        /// Current unique name of the owner, or `None` if unowned.
        owner: Option<Box<str>>,
    },
    /// Name ownership transition for a [`crate::NameGuard`] (`NameAcquired` / `NameLost`).
    Name(NameEvent),
    /// Queue overflowed: `dropped` distinct entries were discarded; consumer must re-read state.
    Resync {
        /// Number of discarded distinct entries since the previous `Resync`.
        dropped: u64,
    },
    /// Reconnected after a bus disconnect/restart: match rules were re-added; state may have changed.
    Reconnected,
}

/// Coalescing key (R11): consecutive property updates within the same epoch collapse per
/// `(path, iface, prop)`; plain signals carry a unique sequence number and bump the epoch.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum SubKey {
    Prop {
        epoch: u64,
        path: OwnedObjectPath,
        iface: OwnedInterfaceName,
        prop: Box<str>,
    },
    Seq(u64),
}

#[derive(Clone)]
pub(crate) enum SubMode {
    General,
    WatchName { name: String },
    NameGuard { name: String, state: Arc<AtomicU8> },
}

pub(crate) struct RebindPayload {
    pub(crate) streams: Vec<MessageStream>,
    pub(crate) owner_stream: Option<MessageStream>,
    pub(crate) initial_owner: Option<OwnedUniqueName>,
}

pub(crate) struct ActiveSub {
    pub(crate) rules: Vec<OwnedMatchRule>,
    pub(crate) rebind_tx: mpsc::UnboundedSender<RebindPayload>,
    pub(crate) watched_name: Option<String>,
    pub(crate) sender_filter_name: Option<String>,
}

pub(crate) struct SubGuard {
    pub(crate) id: u64,
    pub(crate) inner: Arc<BusInner>,
    pub(crate) cancel: Arc<Notify>,
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) done_rx: Option<oneshot::Receiver<()>>,
    pub(crate) watched_name: Option<String>,
}

impl Drop for SubGuard {
    fn drop(&mut self) {
        if let Ok(mut subs) = self.inner.subs.lock() {
            subs.remove(&self.id);
        }
        if let Some(ref name) = self.watched_name
            && let Ok(mut watched) = self.inner.watched_names.lock()
            && let Some(count) = watched.get_mut(name)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                watched.remove(name);
                if let Ok(mut cache) = self.inner.owner_cache.write() {
                    cache.remove(name);
                }
            }
        }
        self.cancelled.store(true, Ordering::Release);
        self.cancel.notify_one();

        if !ouro_runtime::on_async_worker()
            && let Some(done_rx) = self.done_rx.take()
            && let Err(err) = self.inner.exec.run(
                async move {
                    if done_rx.await.is_err() {
                        tracing::debug!(
                            target: "ouro_ipc",
                            "subscription pump exited before completion signal"
                        );
                    }
                },
                Duration::from_millis(500),
            )
        {
            tracing::debug!(
                target: "ouro_ipc",
                error = %err,
                "subscription drop cleanup wait ended early"
            );
        }
    }
}

/// Active D-Bus signal subscription backed by [`ouro_runtime::queue::Coalescing`] (R11).
///
/// Dropping a `Subscription` removes its D-Bus match rule (`RemoveMatch`) and stops its
/// background dispatch task.
pub struct Subscription {
    pub(crate) rx: Coalescing<SubKey, Event>,
    pub(crate) what: &'static str,
    pub(crate) bus_label: BusLabel,
    pub(crate) _guard: SubGuard,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("what", &self.what)
            .field("bus", &self.bus_label)
            .finish_non_exhaustive()
    }
}

fn item_to_event(item: Item<SubKey, Event>) -> Event {
    match item {
        Item::Value(_, ev) => ev,
        Item::Resync { dropped } => Event::Resync { dropped },
    }
}

impl Subscription {
    /// Block the current thread until the next [`Event`] arrives (zero-wakeup while idle).
    ///
    /// Returns [`IpcError::Reentrant`] if called on an async worker thread (R10).
    pub fn recv(&self) -> Result<Event, IpcError> {
        match self.rx.recv() {
            Ok(item) => Ok(item_to_event(item)),
            Err(RecvError::Reentrant { trace }) => Err(IpcError::Reentrant {
                what: self.what,
                trace,
            }),
            Err(RecvError::Closed) => Err(IpcError::Unavailable {
                what: self.what,
                bus: self.bus_label,
                trace: Trace::capture(),
            }),
            Err(RecvError::Timeout) => Err(IpcError::Timeout { what: self.what }),
            Err(_) => Err(IpcError::Runtime {
                what: self.what,
                trace: Trace::capture(),
            }),
        }
    }

    /// Block the current thread up to `d` for the next [`Event`].
    ///
    /// Returns `Ok(None)` if `d` elapses without an event, or [`IpcError::Reentrant`] on an
    /// async worker thread (R10).
    pub fn recv_timeout(&self, d: Duration) -> Result<Option<Event>, IpcError> {
        match self.rx.recv_timeout(d) {
            Ok(item) => Ok(Some(item_to_event(item))),
            Err(RecvError::Timeout) => Ok(None),
            Err(RecvError::Reentrant { trace }) => Err(IpcError::Reentrant {
                what: self.what,
                trace,
            }),
            Err(RecvError::Closed) => Err(IpcError::Unavailable {
                what: self.what,
                bus: self.bus_label,
                trace: Trace::capture(),
            }),
            Err(_) => Err(IpcError::Runtime {
                what: self.what,
                trace: Trace::capture(),
            }),
        }
    }

    /// Drain all currently queued events without blocking.
    pub fn try_iter(&self) -> impl Iterator<Item = Event> + '_ {
        std::iter::from_fn(|| self.rx.try_recv().map(item_to_event))
    }

    /// Convert this subscription into an async [`futures_core::Stream`] of [`Event`]s.
    ///
    /// The underlying D-Bus match rule stays active until the returned stream is dropped.
    pub fn into_stream(self) -> impl Stream<Item = Event> + Send {
        SubscriptionStream {
            inner: Box::pin(self.rx.into_stream()),
            _guard: self._guard,
        }
    }
}

struct SubscriptionStream {
    inner: Pin<Box<dyn Stream<Item = Item<SubKey, Event>> + Send>>,
    _guard: SubGuard,
}

impl Stream for SubscriptionStream {
    type Item = Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner
            .as_mut()
            .poll_next(cx)
            .map(|opt| opt.map(item_to_event))
    }
}
