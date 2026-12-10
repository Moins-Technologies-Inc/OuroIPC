//! Async signal pump, coalescing dispatch, and reconnect match re-registration for
//! [`super::Subscription`].

use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use futures_core::Stream;
use ouro_runtime::queue::{Coalescing, Producer};
use tokio::sync::{Notify, mpsc, oneshot};
use zbus::names::OwnedInterfaceName;
use zbus::{AsyncDrop, MessageStream, OwnedMatchRule, OwnedObjectPath, OwnedVariant};

use crate::CallOpts;
use crate::conn::{BusInner, DBUS_IFACE, PROPS_IFACE, invalidate_connection};
use crate::name::{NameEvent, NameState, encode_name_state};
use crate::sub::sender::{
    IdleOwnerPoll, SenderFilter, get_name_owner_once, name_owner_changed_rule,
};
use crate::sub::{ActiveSub, Event, RebindPayload, SubGuard, SubKey, SubMode, Subscription};

/// Generous internal zbus stream buffer so 10,000-signal bursts never drop inside zbus
/// before reaching our R11 [`Coalescing`] queue.
pub(crate) const STREAM_MAX_QUEUED: NonZeroUsize = NonZeroUsize::MIN.saturating_add(16_383);

/// Parameters needed to spawn a background subscription pump.
pub(crate) struct SpawnSubSpec {
    pub(crate) conn: zbus::Connection,
    pub(crate) rules: Vec<OwnedMatchRule>,
    pub(crate) streams: Vec<MessageStream>,
    pub(crate) sender_filter: SenderFilter,
    pub(crate) mode: SubMode,
    pub(crate) capacity: NonZeroUsize,
    pub(crate) what: &'static str,
    pub(crate) watched_name: Option<String>,
}

struct PumpState {
    inner: Arc<BusInner>,
    conn: zbus::Connection,
    streams: Vec<MessageStream>,
    sender_filter: SenderFilter,
    producer: Producer<SubKey, Event>,
    mode: SubMode,
    seq: u64,
    epoch: u64,
}

struct PumpControl {
    rebind_rx: mpsc::UnboundedReceiver<RebindPayload>,
    cancel: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    done_tx: oneshot::Sender<()>,
}

pub(crate) fn spawn_subscription(inner: &Arc<BusInner>, spec: SpawnSubSpec) -> Subscription {
    let id = inner.next_sub_id.fetch_add(1, Ordering::Relaxed);
    let (producer, rx) = Coalescing::<SubKey, Event>::new(spec.capacity);
    let (rebind_tx, rebind_rx) = mpsc::unbounded_channel();
    let cancel = Arc::new(Notify::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let (done_tx, done_rx) = oneshot::channel();
    let sender_filter_name = spec.sender_filter.well_known_name();

    if let Ok(mut subs) = inner.subs.lock() {
        subs.insert(
            id,
            ActiveSub {
                rules: spec.rules,
                rebind_tx,
                watched_name: spec.watched_name.clone(),
                sender_filter_name,
            },
        );
    }

    let state = PumpState {
        inner: Arc::clone(inner),
        conn: spec.conn,
        streams: spec.streams,
        sender_filter: spec.sender_filter,
        producer,
        mode: spec.mode,
        seq: 0,
        epoch: 0,
    };
    let ctrl = PumpControl {
        rebind_rx,
        cancel: Arc::clone(&cancel),
        cancelled: Arc::clone(&cancelled),
        done_tx,
    };
    drop(inner.exec.async_spawn("ipc.sub.pump", async move {
        run_sub_pump(state, ctrl).await;
    }));

    Subscription {
        rx,
        what: spec.what,
        bus_label: inner.kind.label(),
        _guard: SubGuard {
            id,
            inner: Arc::clone(inner),
            cancel,
            cancelled,
            done_rx: Some(done_rx),
            watched_name: spec.watched_name,
        },
    }
}

enum PumpEvent {
    Cancelled,
    Rebound(Box<RebindPayload>),
    Message(Result<zbus::message::Message, zbus::Error>),
    StreamEnded,
}

async fn drop_rebind_payload(payload: RebindPayload) {
    for s in payload.streams {
        s.async_drop().await;
    }
    if let Some(os) = payload.owner_stream {
        os.async_drop().await;
    }
}

fn mark_name_lost_if_owner(state: &mut PumpState) -> bool {
    if let SubMode::NameGuard {
        ref name,
        state: ref name_state,
    } = state.mode
    {
        let prev = name_state.swap(encode_name_state(NameState::Lost), Ordering::AcqRel);
        if prev == encode_name_state(NameState::Owner) {
            tracing::info!(
                target: "ouro_ipc",
                name = %name,
                state = "Lost",
                "D-Bus name lost on disconnect"
            );
            let s = state.seq;
            state.seq = state.seq.wrapping_add(1);
            state.epoch = state.epoch.wrapping_add(1);
            return state
                .producer
                .push(SubKey::Seq(s), Event::Name(NameEvent::Lost))
                .is_ok();
        }
    }
    true
}

async fn apply_rebind(state: &mut PumpState, payload: RebindPayload) -> bool {
    for old in state.streams.drain(..) {
        old.async_drop().await;
    }
    state.sender_filter.async_drop_stream().await;

    if !mark_name_lost_if_owner(state) {
        drop_rebind_payload(payload).await;
        return false;
    }

    let s = state.seq;
    state.seq = state.seq.wrapping_add(1);
    state.epoch = state.epoch.wrapping_add(1);
    if state
        .producer
        .push(SubKey::Seq(s), Event::Reconnected)
        .is_err()
    {
        tracing::debug!(
            target: "ouro_ipc",
            "subscription receiver gone before Reconnected event"
        );
        drop_rebind_payload(payload).await;
        return false;
    }

    if let Some(c) = state.inner.conn.lock().await.clone() {
        state.conn = c;
    }
    state.streams = payload.streams;
    state
        .sender_filter
        .rebind(payload.owner_stream, payload.initial_owner);
    true
}

async fn run_sub_pump(mut state: PumpState, mut ctrl: PumpControl) {
    loop {
        if ctrl.cancelled.load(Ordering::Acquire) {
            break;
        }

        if state.streams.is_empty() {
            match wait_for_rebind_or_cancel(&mut ctrl).await {
                Some(payload) => {
                    if !apply_rebind(&mut state, payload).await {
                        break;
                    }
                }
                None => break,
            }
            continue;
        }

        let action =
            poll_next_pump_event(&mut state.streams, &mut state.sender_filter, &mut ctrl).await;
        match action {
            PumpEvent::Cancelled => break,
            PumpEvent::Rebound(payload) => {
                if !apply_rebind(&mut state, *payload).await {
                    break;
                }
            }
            PumpEvent::Message(Ok(msg)) => {
                if !state.sender_filter.matches_sender(&msg) {
                    continue;
                }
                if !dispatch_message(&mut state, msg) {
                    break;
                }
            }
            PumpEvent::Message(Err(_)) | PumpEvent::StreamEnded => {
                invalidate_connection(&state.inner, &state.conn).await;
                for old in state.streams.drain(..) {
                    old.async_drop().await;
                }
                state.sender_filter.async_drop_stream().await;

                if !mark_name_lost_if_owner(&mut state) {
                    break;
                }

                // Wait with zero armed timers until either reconnected or cancelled.
                match wait_for_rebind_or_cancel(&mut ctrl).await {
                    Some(payload) => {
                        if !apply_rebind(&mut state, payload).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    }

    for stream in state.streams {
        stream.async_drop().await;
    }
    state.sender_filter.async_drop_stream().await;
    if ctrl.done_tx.send(()).is_err() {
        tracing::debug!(
            target: "ouro_ipc",
            "subscription drop waiter already gone"
        );
    }
}

async fn poll_next_pump_event(
    streams: &mut [MessageStream],
    sender_filter: &mut SenderFilter,
    ctrl: &mut PumpControl,
) -> PumpEvent {
    let notified = ctrl.cancel.notified();
    let mut notified = std::pin::pin!(notified);
    poll_fn(|cx| {
        loop {
            if ctrl.cancelled.load(Ordering::Acquire) || notified.as_mut().poll(cx).is_ready() {
                return Poll::Ready(PumpEvent::Cancelled);
            }
            match ctrl.rebind_rx.poll_recv(cx) {
                Poll::Ready(Some(payload)) => {
                    return Poll::Ready(PumpEvent::Rebound(Box::new(payload)));
                }
                Poll::Ready(None) => return Poll::Ready(PumpEvent::Cancelled),
                Poll::Pending => {}
            }
            let mut any_pending = false;
            for stream in streams.iter_mut() {
                match Pin::new(stream).poll_next(cx) {
                    Poll::Ready(Some(Ok(msg))) => {
                        if let Err(owner_err) =
                            sender_filter.advance_to_signal_pos(msg.recv_position())
                        {
                            return match owner_err {
                                Some(err) => Poll::Ready(PumpEvent::Message(Err(err))),
                                None => Poll::Ready(PumpEvent::StreamEnded),
                            };
                        }
                        return Poll::Ready(PumpEvent::Message(Ok(msg)));
                    }
                    Poll::Ready(Some(Err(err))) => {
                        return Poll::Ready(PumpEvent::Message(Err(err)));
                    }
                    Poll::Ready(None) => return Poll::Ready(PumpEvent::StreamEnded),
                    Poll::Pending => any_pending = true,
                }
            }
            if !any_pending {
                return Poll::Ready(PumpEvent::StreamEnded);
            }
            match sender_filter.poll_when_signals_idle(cx) {
                Poll::Ready(IdleOwnerPoll::Buffered) => continue,
                Poll::Ready(IdleOwnerPoll::Closed(Some(err))) => {
                    return Poll::Ready(PumpEvent::Message(Err(err)));
                }
                Poll::Ready(IdleOwnerPoll::Closed(None)) => {
                    return Poll::Ready(PumpEvent::StreamEnded);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

async fn wait_for_rebind_or_cancel(ctrl: &mut PumpControl) -> Option<RebindPayload> {
    let notified = ctrl.cancel.notified();
    let mut notified = std::pin::pin!(notified);
    poll_fn(|cx| {
        if ctrl.cancelled.load(Ordering::Acquire) || notified.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match ctrl.rebind_rx.poll_recv(cx) {
            Poll::Ready(Some(payload)) => Poll::Ready(Some(payload)),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

fn dispatch_message(state: &mut PumpState, msg: zbus::message::Message) -> bool {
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

    match &state.mode {
        SubMode::NameGuard {
            name,
            state: name_state,
        } => {
            if iface_str == Some(DBUS_IFACE)
                && let Ok(sig_name) = msg.body().deserialize::<String>()
                && sig_name == *name
            {
                if member_str == Some("NameAcquired") {
                    name_state.store(encode_name_state(NameState::Owner), Ordering::Release);
                    tracing::info!(target: "ouro_ipc", name = %name, state = "Owner", "D-Bus name acquired");
                    let s = state.seq;
                    state.seq = state.seq.wrapping_add(1);
                    state.epoch = state.epoch.wrapping_add(1);
                    return state
                        .producer
                        .push(SubKey::Seq(s), Event::Name(NameEvent::Acquired))
                        .is_ok();
                } else if member_str == Some("NameLost") {
                    name_state.store(encode_name_state(NameState::Lost), Ordering::Release);
                    tracing::info!(target: "ouro_ipc", name = %name, state = "Lost", "D-Bus name lost");
                    let s = state.seq;
                    state.seq = state.seq.wrapping_add(1);
                    state.epoch = state.epoch.wrapping_add(1);
                    return state
                        .producer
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
                if let Ok(mut cache) = state.inner.owner_cache.write() {
                    cache.insert(changed_name.clone(), owner_opt.clone());
                }
                tracing::debug!(
                    target: "ouro_ipc",
                    name = %changed_name,
                    owner = owner_opt.as_deref().unwrap_or(""),
                    "D-Bus owner cache updated"
                );
                let s = state.seq;
                state.seq = state.seq.wrapping_add(1);
                state.epoch = state.epoch.wrapping_add(1);
                return state
                    .producer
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
                let cur_epoch = state.epoch;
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
                    if state.producer.push(key, ev).is_err() {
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
                    if state.producer.push(key, ev).is_err() {
                        return false;
                    }
                }
                return true;
            }

            let s = state.seq;
            state.seq = state.seq.wrapping_add(1);
            state.epoch = state.epoch.wrapping_add(1);
            state
                .producer
                .push(SubKey::Seq(s), Event::Signal(msg))
                .is_ok()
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
                    entry.watched_name.clone(),
                    entry.sender_filter_name.clone(),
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
    for (rules, rebind_tx, watched_name, sender_filter_name) in entries {
        let mut owner_stream = None;
        let mut initial_owner = None;
        if let Some(ref wk_name) = sender_filter_name {
            let Ok(owner_rule) = name_owner_changed_rule(wk_name, "ipc") else {
                continue;
            };
            match ouro_runtime::time::timeout(
                seed_timeout,
                MessageStream::for_match_rule(owner_rule, conn, Some(STREAM_MAX_QUEUED)),
            )
            .await
            {
                Ok(Ok(stream)) => owner_stream = Some(stream),
                Ok(Err(err)) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        error = %err,
                        name = %wk_name,
                        "failed to re-add companion NameOwnerChanged match rule after reconnect"
                    );
                    continue;
                }
                Err(_elapsed) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        name = %wk_name,
                        "timed out re-adding companion NameOwnerChanged match rule after reconnect"
                    );
                    continue;
                }
            }
            match get_name_owner_once(conn, wk_name, seed_timeout).await {
                Ok(owner) => initial_owner = owner,
                Err(err) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        ?err,
                        name = %wk_name,
                        "failed to re-seed sender owner after reconnect"
                    );
                    if let Some(s) = owner_stream.take() {
                        s.async_drop().await;
                    }
                    continue;
                }
            }
        }

        let mut new_streams = Vec::with_capacity(rules.len());
        let mut ok = true;
        for rule in rules {
            match ouro_runtime::time::timeout(
                seed_timeout,
                MessageStream::for_match_rule(rule, conn, Some(STREAM_MAX_QUEUED)),
            )
            .await
            {
                Ok(Ok(stream)) => new_streams.push(stream),
                Ok(Err(err)) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        error = %err,
                        "failed to re-add D-Bus match rule after reconnect"
                    );
                    ok = false;
                    break;
                }
                Err(_elapsed) => {
                    tracing::warn!(
                        target: "ouro_ipc",
                        "timed out re-adding D-Bus match rule after reconnect"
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
            if let Some(s) = owner_stream {
                s.async_drop().await;
            }
            continue;
        }
        if let Some(name) = watched_name {
            seed_owner_cache_entry(inner, conn, &name, seed_timeout).await;
        }
        if rebind_tx
            .send(RebindPayload {
                streams: new_streams,
                owner_stream,
                initial_owner,
            })
            .is_err()
        {
            tracing::debug!(
                target: "ouro_ipc",
                "subscription pump closed before rebind delivery"
            );
        }
    }
}

pub(crate) async fn seed_owner_cache_entry(
    inner: &BusInner,
    conn: &zbus::Connection,
    name: &str,
    deadline: Duration,
) {
    match get_name_owner_once(conn, name, deadline).await {
        Ok(owner_opt) => {
            if let Ok(mut cache) = inner.owner_cache.write() {
                cache.insert(name.to_owned(), owner_opt.map(|o| o.as_str().to_owned()));
            }
        }
        Err(err) => {
            tracing::warn!(
                target: "ouro_ipc",
                name = %name,
                ?err,
                "failed to seed owner cache; clearing stale entry"
            );
            if let Ok(mut cache) = inner.owner_cache.write() {
                cache.remove(name);
            }
        }
    }
}
