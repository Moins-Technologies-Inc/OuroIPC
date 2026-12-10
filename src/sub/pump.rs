//! Async signal pump, coalescing dispatch, and reconnect match re-registration for
//! [`super::Subscription`].

use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use futures_core::Stream;
use ouro_runtime::queue::{Coalescing, Producer};
use tokio::sync::{Notify, mpsc, oneshot};
use zbus::names::OwnedInterfaceName;
use zbus::{AsyncDrop, MessageStream, OwnedMatchRule, OwnedObjectPath, OwnedVariant};

use crate::conn::{
    BusInner, CallSpec, DBUS_DEST, DBUS_IFACE, DBUS_PATH, PROPS_IFACE, call_uncached,
    check_reentrancy, get_or_connect, invalidate_connection, name_has_owner_once,
};
use crate::error::{is_connection_error, map_run_error, map_zbus_error};
use crate::name::{NameEvent, NameState, encode_name_state};
use crate::sub::{ActiveSub, Event, Match, SubGuard, SubKey, SubMode, SubOpts, Subscription};
use crate::target::validate_bus_name;
use crate::{CallOpts, IpcError, ServiceUnknownReason, Target};

/// Generous internal zbus stream buffer so 10,000-signal bursts never drop inside zbus
/// before reaching our R11 [`Coalescing`] queue.
pub(crate) const STREAM_MAX_QUEUED: NonZeroUsize = NonZeroUsize::MIN.saturating_add(16_383);

fn resolve_queue_cap(inner: &BusInner, opts: SubOpts) -> NonZeroUsize {
    if let Some(cap) = opts.queue_capacity {
        return cap;
    }
    let cfg_cap = usize::try_from(*inner.cfg.subscription_queue()).unwrap_or(256);
    NonZeroUsize::new(cfg_cap).unwrap_or(NonZeroUsize::MIN)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_subscription(
    inner: &Arc<BusInner>,
    conn: zbus::Connection,
    rules: Vec<OwnedMatchRule>,
    streams: Vec<MessageStream>,
    mode: SubMode,
    capacity: NonZeroUsize,
    what: &'static str,
    watched_name: Option<String>,
) -> Subscription {
    let id = inner.next_sub_id.fetch_add(1, Ordering::Relaxed);
    let (producer, rx) = Coalescing::<SubKey, Event>::new(capacity);
    let (rebind_tx, rebind_rx) = mpsc::unbounded_channel();
    let cancel = Arc::new(Notify::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let (done_tx, done_rx) = oneshot::channel();
    let seq = Arc::new(AtomicU64::new(0));
    let epoch = Arc::new(AtomicU64::new(0));

    if let Ok(mut subs) = inner.subs.lock() {
        subs.insert(
            id,
            ActiveSub {
                rules,
                rebind_tx,
                producer: producer.clone(),
                seq: Arc::clone(&seq),
                epoch: Arc::clone(&epoch),
                watched_name: watched_name.clone(),
            },
        );
    }

    let pump_inner = Arc::clone(inner);
    let pump_cancel = Arc::clone(&cancel);
    let pump_cancelled = Arc::clone(&cancelled);
    drop(inner.exec.async_spawn("ipc.sub.pump", async move {
        run_sub_pump(
            pump_inner,
            conn,
            streams,
            rebind_rx,
            pump_cancel,
            pump_cancelled,
            done_tx,
            producer,
            mode,
            seq,
            epoch,
        )
        .await;
    }));

    Subscription {
        rx,
        what,
        bus_label: inner.kind.label(),
        _guard: SubGuard {
            id,
            inner: Arc::clone(inner),
            cancel,
            cancelled,
            done_rx: Some(done_rx),
            watched_name,
        },
    }
}

enum PumpEvent {
    Cancelled,
    Rebound(Vec<MessageStream>),
    Message(Result<zbus::message::Message, zbus::Error>),
    StreamEnded,
}

#[allow(clippy::too_many_arguments)]
async fn run_sub_pump(
    inner: Arc<BusInner>,
    mut conn: zbus::Connection,
    mut streams: Vec<MessageStream>,
    mut rebind_rx: mpsc::UnboundedReceiver<Vec<MessageStream>>,
    cancel: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    done_tx: oneshot::Sender<()>,
    producer: Producer<SubKey, Event>,
    mode: SubMode,
    seq: Arc<AtomicU64>,
    epoch: Arc<AtomicU64>,
) {
    loop {
        if cancelled.load(Ordering::Acquire) {
            break;
        }

        let action = poll_next_pump_event(&mut streams, &mut rebind_rx, &cancel, &cancelled).await;
        match action {
            PumpEvent::Cancelled => break,
            PumpEvent::Rebound(new_streams) => {
                for old in streams.drain(..) {
                    old.async_drop().await;
                }
                streams = new_streams;
            }
            PumpEvent::Message(Ok(msg)) => {
                if !dispatch_message(&inner, &producer, &mode, &seq, &epoch, msg) {
                    break;
                }
            }
            PumpEvent::Message(Err(_)) | PumpEvent::StreamEnded => {
                invalidate_connection(&inner, &conn).await;
                for old in streams.drain(..) {
                    old.async_drop().await;
                }
                // Wait with zero armed timers until either reconnected or cancelled.
                match wait_for_rebind_or_cancel(&mut rebind_rx, &cancel, &cancelled).await {
                    Some(new_streams) => {
                        if let Some(c) = inner.conn.lock().await.clone() {
                            conn = c;
                        }
                        streams = new_streams;
                    }
                    None => break,
                }
            }
        }
    }

    for stream in streams {
        stream.async_drop().await;
    }
    if done_tx.send(()).is_err() {
        tracing::debug!(
            target: "ouro_ipc",
            "subscription drop waiter already gone"
        );
    }
}

async fn poll_next_pump_event(
    streams: &mut [MessageStream],
    rebind_rx: &mut mpsc::UnboundedReceiver<Vec<MessageStream>>,
    cancel: &Notify,
    cancelled: &AtomicBool,
) -> PumpEvent {
    let notified = cancel.notified();
    let mut notified = std::pin::pin!(notified);
    poll_fn(|cx| {
        if cancelled.load(Ordering::Acquire) || notified.as_mut().poll(cx).is_ready() {
            return Poll::Ready(PumpEvent::Cancelled);
        }
        match rebind_rx.poll_recv(cx) {
            Poll::Ready(Some(new_streams)) => return Poll::Ready(PumpEvent::Rebound(new_streams)),
            Poll::Ready(None) => return Poll::Ready(PumpEvent::Cancelled),
            Poll::Pending => {}
        }
        let mut any_pending = false;
        for stream in streams.iter_mut() {
            match Pin::new(stream).poll_next(cx) {
                Poll::Ready(Some(msg)) => return Poll::Ready(PumpEvent::Message(msg)),
                Poll::Ready(None) => return Poll::Ready(PumpEvent::StreamEnded),
                Poll::Pending => any_pending = true,
            }
        }
        if any_pending {
            Poll::Pending
        } else {
            Poll::Ready(PumpEvent::StreamEnded)
        }
    })
    .await
}

async fn wait_for_rebind_or_cancel(
    rebind_rx: &mut mpsc::UnboundedReceiver<Vec<MessageStream>>,
    cancel: &Notify,
    cancelled: &AtomicBool,
) -> Option<Vec<MessageStream>> {
    let notified = cancel.notified();
    let mut notified = std::pin::pin!(notified);
    poll_fn(|cx| {
        if cancelled.load(Ordering::Acquire) || notified.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match rebind_rx.poll_recv(cx) {
            Poll::Ready(Some(new_streams)) => Poll::Ready(Some(new_streams)),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

fn dispatch_message(
    inner: &BusInner,
    producer: &Producer<SubKey, Event>,
    mode: &SubMode,
    seq: &AtomicU64,
    epoch: &AtomicU64,
    msg: zbus::message::Message,
) -> bool {
    let hdr = msg.header();
    let iface_str = hdr.interface().map(|i| i.as_str());
    let member_str = hdr.member().map(|m| m.as_str());
    tracing::trace!(
        target: "ouro_ipc",
        sender = hdr.sender().map(|s| s.as_str()).unwrap_or(""),
        path = hdr.path().map(|p| p.as_str()).unwrap_or(""),
        iface = iface_str.unwrap_or(""),
        member = member_str.unwrap_or(""),
        "D-Bus signal received"
    );

    match mode {
        SubMode::NameGuard { name, state } => {
            if iface_str == Some(DBUS_IFACE)
                && let Ok(sig_name) = msg.body().deserialize::<String>()
                && sig_name == *name
            {
                if member_str == Some("NameAcquired") {
                    state.store(encode_name_state(NameState::Owner), Ordering::Release);
                    tracing::info!(target: "ouro_ipc", name = %name, state = "Owner", "D-Bus name acquired");
                    let s = seq.fetch_add(1, Ordering::Relaxed);
                    epoch.fetch_add(1, Ordering::Relaxed);
                    return producer
                        .push(SubKey::Seq(s), Event::Name(NameEvent::Acquired))
                        .is_ok();
                } else if member_str == Some("NameLost") {
                    state.store(encode_name_state(NameState::Lost), Ordering::Release);
                    tracing::info!(target: "ouro_ipc", name = %name, state = "Lost", "D-Bus name lost");
                    let s = seq.fetch_add(1, Ordering::Relaxed);
                    epoch.fetch_add(1, Ordering::Relaxed);
                    return producer
                        .push(SubKey::Seq(s), Event::Name(NameEvent::Lost))
                        .is_ok();
                }
            }
            true
        }
        SubMode::WatchName { name } => {
            if iface_str == Some(DBUS_IFACE)
                && member_str == Some("NameOwnerChanged")
                && let Ok((changed_name, _old_owner, new_owner)) =
                    msg.body().deserialize::<(String, String, String)>()
                && changed_name == *name
            {
                let owner_opt = if new_owner.is_empty() {
                    None
                } else {
                    Some(new_owner)
                };
                if let Ok(mut cache) = inner.owner_cache.write() {
                    cache.insert(changed_name.clone(), owner_opt.clone());
                }
                tracing::debug!(
                    target: "ouro_ipc",
                    name = %changed_name,
                    owner = owner_opt.as_deref().unwrap_or(""),
                    "D-Bus owner cache updated"
                );
                let s = seq.fetch_add(1, Ordering::Relaxed);
                epoch.fetch_add(1, Ordering::Relaxed);
                return producer
                    .push(
                        SubKey::Seq(s),
                        Event::NameOwner {
                            name: changed_name.into_boxed_str(),
                            owner: owner_opt.map(String::into_boxed_str),
                        },
                    )
                    .is_ok();
            }
            true
        }
        SubMode::General => {
            if iface_str == Some(PROPS_IFACE)
                && member_str == Some("PropertiesChanged")
                && let Some(path_ref) = hdr.path()
                && let Ok((prop_iface, changed, invalidated)) =
                    msg.body()
                        .deserialize::<(String, HashMap<String, OwnedVariant>, Vec<String>)>()
                && let Ok(owned_iface) = OwnedInterfaceName::try_from(prop_iface)
            {
                let owned_path = OwnedObjectPath::from(path_ref.to_owned());
                let cur_epoch = epoch.load(Ordering::Acquire);
                for (prop, value) in changed {
                    let prop_box: Box<str> = prop.into_boxed_str();
                    let key = SubKey::Prop {
                        epoch: cur_epoch,
                        path: owned_path.clone(),
                        iface: owned_iface.clone(),
                        prop: prop_box.clone(),
                    };
                    let ev = Event::Prop {
                        path: owned_path.clone(),
                        iface: owned_iface.clone(),
                        prop: prop_box,
                        value: Some(value),
                    };
                    if producer.push(key, ev).is_err() {
                        return false;
                    }
                }
                for prop in invalidated {
                    let prop_box: Box<str> = prop.into_boxed_str();
                    let key = SubKey::Prop {
                        epoch: cur_epoch,
                        path: owned_path.clone(),
                        iface: owned_iface.clone(),
                        prop: prop_box.clone(),
                    };
                    let ev = Event::Prop {
                        path: owned_path.clone(),
                        iface: owned_iface.clone(),
                        prop: prop_box,
                        value: None,
                    };
                    if producer.push(key, ev).is_err() {
                        return false;
                    }
                }
                return true;
            }

            let s = seq.fetch_add(1, Ordering::Relaxed);
            epoch.fetch_add(1, Ordering::Release);
            producer.push(SubKey::Seq(s), Event::Signal(msg)).is_ok()
        }
    }
}

pub(crate) async fn reestablish_subscriptions(inner: &Arc<BusInner>, conn: &zbus::Connection) {
    let entries: Vec<_> = {
        let Ok(subs) = inner.subs.lock() else {
            return;
        };
        if subs.is_empty() {
            return;
        }
        subs.values()
            .map(|entry| {
                (
                    entry.rules.clone(),
                    entry.rebind_tx.clone(),
                    entry.producer.clone(),
                    Arc::clone(&entry.seq),
                    Arc::clone(&entry.epoch),
                    entry.watched_name.clone(),
                )
            })
            .collect()
    };

    tracing::warn!(
        target: "ouro_ipc",
        count = entries.len(),
        "re-establishing D-Bus subscriptions after reconnect"
    );

    let seed_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    for (rules, rebind_tx, producer, seq, epoch, watched_name) in entries {
        let mut new_streams = Vec::with_capacity(rules.len());
        let mut ok = true;
        for rule in rules {
            match MessageStream::for_match_rule(rule, conn, Some(STREAM_MAX_QUEUED)).await {
                Ok(stream) => new_streams.push(stream),
                Err(err) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        error = %err,
                        "failed to re-add D-Bus match rule after reconnect"
                    );
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            for s in new_streams {
                s.async_drop().await;
            }
            continue;
        }
        if let Some(name) = watched_name {
            seed_owner_cache_entry(inner, conn, &name, seed_timeout).await;
        }
        if rebind_tx.send(new_streams).is_err() {
            tracing::debug!(
                target: "ouro_ipc",
                "subscription pump closed before rebind delivery"
            );
            continue;
        }
        let s = seq.fetch_add(1, Ordering::Relaxed);
        epoch.fetch_add(1, Ordering::Release);
        if producer.push(SubKey::Seq(s), Event::Reconnected).is_err() {
            tracing::debug!(
                target: "ouro_ipc",
                "subscription receiver gone before Reconnected event"
            );
        }
    }
}

async fn seed_owner_cache_entry(
    inner: &BusInner,
    conn: &zbus::Connection,
    name: &str,
    deadline: Duration,
) {
    let spec = CallSpec {
        dest: DBUS_DEST,
        path: DBUS_PATH,
        iface: DBUS_IFACE,
        method: "GetNameOwner",
        flags: zbus::proxy::MethodFlags::NO_AUTO_START,
        deadline,
    };
    let owner = call_uncached::<(&str,), String>(conn, &spec, &(name,))
        .await
        .ok();
    if let Ok(mut cache) = inner.owner_cache.write() {
        cache.insert(name.to_owned(), owner);
    }
}

pub(crate) fn subscribe_impl(
    inner: &Arc<BusInner>,
    rule: Match<'_>,
    opts: SubOpts,
) -> Result<Subscription, IpcError> {
    let owned_rule = rule.to_owned_match_rule(opts.what)?;
    check_reentrancy(opts.what)?;

    let capacity = resolve_queue_cap(inner, opts);
    let bus_label = inner.kind.label();
    let call_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    let outer_deadline = call_timeout.saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let what = opts.what;

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, what, true).await?;
                let stream = match ouro_runtime::time::timeout(
                    call_timeout,
                    MessageStream::for_match_rule(
                        owned_rule.clone(),
                        &conn,
                        Some(STREAM_MAX_QUEUED),
                    ),
                )
                .await
                {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(err)) => {
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, what, bus_label, None));
                    }
                    Err(_elapsed) => return Err(IpcError::Timeout { what }),
                };

                Ok(spawn_subscription(
                    &inner_clone,
                    conn,
                    vec![owned_rule],
                    vec![stream],
                    SubMode::General,
                    capacity,
                    what,
                    None,
                ))
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, what))?
}

pub(crate) fn watch_props_impl(
    inner: &Arc<BusInner>,
    to: &Target<'_>,
) -> Result<Subscription, IpcError> {
    to.validate()?;
    check_reentrancy(to.what)?;

    let rule = Match::signal()
        .sender(to.dest)
        .path(to.path)
        .interface(PROPS_IFACE)
        .member("PropertiesChanged")
        .arg0(to.iface);
    let owned_rule = rule.to_owned_match_rule(to.what)?;
    let capacity = resolve_queue_cap(
        inner,
        SubOpts {
            queue_capacity: None,
            what: to.what,
        },
    );

    let bus_label = inner.kind.label();
    let call_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    let outer_deadline = call_timeout
        .saturating_mul(2)
        .saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let dest = to.dest.to_owned();
    let check_owner = !to.is_unique_name();
    let what = to.what;

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, what, true).await?;
                if check_owner {
                    match name_has_owner_once(&conn, &dest, call_timeout).await {
                        Ok(true) => {}
                        Ok(false) => {
                            return Err(IpcError::ServiceUnknown {
                                what,
                                reason: ServiceUnknownReason::NotRunning,
                            });
                        }
                        Err(Err(())) => return Err(IpcError::Timeout { what }),
                        Err(Ok(err)) => {
                            if is_connection_error(&err) {
                                invalidate_connection(&inner_clone, &conn).await;
                            }
                            return Err(map_zbus_error(&err, what, bus_label, Some(DBUS_IFACE)));
                        }
                    }
                }

                let stream = match ouro_runtime::time::timeout(
                    call_timeout,
                    MessageStream::for_match_rule(
                        owned_rule.clone(),
                        &conn,
                        Some(STREAM_MAX_QUEUED),
                    ),
                )
                .await
                {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(err)) => {
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, what, bus_label, None));
                    }
                    Err(_elapsed) => return Err(IpcError::Timeout { what }),
                };

                Ok(spawn_subscription(
                    &inner_clone,
                    conn,
                    vec![owned_rule],
                    vec![stream],
                    SubMode::General,
                    capacity,
                    what,
                    None,
                ))
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, what))?
}

pub(crate) fn watch_name_impl(inner: &Arc<BusInner>, name: &str) -> Result<Subscription, IpcError> {
    validate_bus_name(name, "dbus")?;
    check_reentrancy("dbus")?;

    let rule = Match::signal()
        .sender(DBUS_DEST)
        .path(DBUS_PATH)
        .interface(DBUS_IFACE)
        .member("NameOwnerChanged")
        .arg0(name);
    let owned_rule = rule.to_owned_match_rule("dbus")?;
    let capacity = resolve_queue_cap(
        inner,
        SubOpts {
            queue_capacity: None,
            what: "dbus",
        },
    );

    let bus_label = inner.kind.label();
    let call_timeout = CallOpts::DEFAULT.resolve_timeout(&inner.cfg);
    let outer_deadline = call_timeout
        .saturating_mul(2)
        .saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let target_name = name.to_owned();

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, "dbus", true).await?;
                let stream = match ouro_runtime::time::timeout(
                    call_timeout,
                    MessageStream::for_match_rule(
                        owned_rule.clone(),
                        &conn,
                        Some(STREAM_MAX_QUEUED),
                    ),
                )
                .await
                {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(err)) => {
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, "dbus", bus_label, Some(DBUS_IFACE)));
                    }
                    Err(_elapsed) => return Err(IpcError::Timeout { what: "dbus" }),
                };

                if let Ok(mut watched) = inner_clone.watched_names.lock() {
                    *watched.entry(target_name.clone()).or_insert(0) += 1;
                }
                seed_owner_cache_entry(&inner_clone, &conn, &target_name, call_timeout).await;

                Ok(spawn_subscription(
                    &inner_clone,
                    conn,
                    vec![owned_rule],
                    vec![stream],
                    SubMode::WatchName {
                        name: target_name.clone(),
                    },
                    capacity,
                    "dbus",
                    Some(target_name),
                ))
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, "dbus"))?
}
