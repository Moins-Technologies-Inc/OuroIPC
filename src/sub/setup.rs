//! Subscription setup entry points (`subscribe_impl`, `watch_props_impl`, `watch_name_impl`).

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use ouro_runtime::error::Trace;
use zbus::names::OwnedUniqueName;
use zbus::{AsyncDrop, MessageStream};

use crate::conn::{
    BusInner, DBUS_DEST, DBUS_IFACE, DBUS_PATH, PROPS_IFACE, check_reentrancy, get_or_connect,
    invalidate_connection,
};
use crate::error::{is_connection_error, map_run_error, map_zbus_error};
use crate::sub::pump::{
    STREAM_MAX_QUEUED, SpawnSubSpec, seed_owner_cache_entry, spawn_subscription,
};
use crate::sub::sender::{
    SenderFilter, WellKnownSender, get_name_owner_once, name_owner_changed_rule,
};
use crate::sub::{Match, SubMode, SubOpts, Subscription};
use crate::target::validate_bus_name;
use crate::{CallOpts, IpcError, ServiceUnknownReason, Target};

fn resolve_queue_cap(inner: &BusInner, opts: SubOpts) -> NonZeroUsize {
    if let Some(cap) = opts.queue_capacity {
        return cap;
    }
    let cfg_cap = usize::try_from(*inner.cfg.subscription_queue()).unwrap_or(256);
    NonZeroUsize::new(cfg_cap).unwrap_or(NonZeroUsize::MIN)
}

async fn setup_sender_filter(
    inner: &Arc<BusInner>,
    conn: &zbus::Connection,
    sender: Option<&str>,
    require_running: bool,
    call_timeout: Duration,
    what: &'static str,
) -> Result<SenderFilter, IpcError> {
    let bus_label = inner.kind.label();
    let Some(sender_str) = sender else {
        return Ok(SenderFilter::None);
    };
    if sender_str == DBUS_DEST {
        return Ok(SenderFilter::BusDaemon);
    }
    if sender_str.starts_with(':') {
        let unique = OwnedUniqueName::try_from(sender_str.to_owned()).map_err(|err| {
            tracing::debug!(target: "ouro_ipc", what, error = %err, "invalid unique sender name");
            IpcError::InvalidTarget {
                what,
                field: "dest",
                trace: Trace::capture(),
            }
        })?;
        return Ok(SenderFilter::Unique(unique));
    }

    // F1: Register companion NameOwnerChanged stream BEFORE querying GetNameOwner (NO_AUTO_START).
    let owner_rule = name_owner_changed_rule(sender_str, what)?;
    let owner_stream = match ouro_runtime::time::timeout(
        call_timeout,
        MessageStream::for_match_rule(owner_rule, conn, Some(STREAM_MAX_QUEUED)),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(err)) => {
            if is_connection_error(&err) {
                invalidate_connection(inner, conn).await;
            }
            return Err(map_zbus_error(&err, what, bus_label, Some(DBUS_IFACE)));
        }
        Err(_elapsed) => return Err(IpcError::Timeout { what }),
    };

    let initial_owner = match get_name_owner_once(conn, sender_str, call_timeout).await {
        Ok(owner) => owner,
        Err(Err(())) => {
            owner_stream.async_drop().await;
            return Err(IpcError::Timeout { what });
        }
        Err(Ok(err)) => {
            owner_stream.async_drop().await;
            if is_connection_error(&err) {
                invalidate_connection(inner, conn).await;
            }
            return Err(map_zbus_error(&err, what, bus_label, Some(DBUS_IFACE)));
        }
    };

    if require_running && initial_owner.is_none() {
        owner_stream.async_drop().await;
        return Err(IpcError::ServiceUnknown {
            what,
            reason: ServiceUnknownReason::NotRunning,
        });
    }

    Ok(SenderFilter::WellKnown(Box::new(WellKnownSender {
        name: sender_str.to_owned(),
        owner: initial_owner,
        owner_stream: Some(owner_stream),
        pending_owner_msg: None,
    })))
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
    let outer_deadline = call_timeout
        .saturating_mul(3)
        .saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let sender_owned = rule.sender.map(str::to_owned);
    let what = opts.what;

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, what, true).await?;
                let mut sender_filter = setup_sender_filter(
                    &inner_clone,
                    &conn,
                    sender_owned.as_deref(),
                    false,
                    call_timeout,
                    what,
                )
                .await?;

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
                        sender_filter.async_drop_stream().await;
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, what, bus_label, None));
                    }
                    Err(_elapsed) => {
                        sender_filter.async_drop_stream().await;
                        return Err(IpcError::Timeout { what });
                    }
                };

                Ok(spawn_subscription(
                    &inner_clone,
                    SpawnSubSpec {
                        conn,
                        rules: vec![owned_rule],
                        streams: vec![stream],
                        sender_filter,
                        mode: SubMode::General,
                        capacity,
                        what,
                        watched_name: None,
                    },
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
        .saturating_mul(3)
        .saturating_add(inner.connect_budget());
    let inner_clone = Arc::clone(inner);
    let dest = to.dest.to_owned();
    let require_running = !to.is_unique_name() && to.dest != DBUS_DEST;
    let what = to.what;

    inner
        .exec
        .run(
            async move {
                let conn = get_or_connect(&inner_clone, what, true).await?;
                let mut sender_filter = setup_sender_filter(
                    &inner_clone,
                    &conn,
                    Some(dest.as_str()),
                    require_running,
                    call_timeout,
                    what,
                )
                .await?;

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
                        sender_filter.async_drop_stream().await;
                        if is_connection_error(&err) {
                            invalidate_connection(&inner_clone, &conn).await;
                        }
                        return Err(map_zbus_error(&err, what, bus_label, None));
                    }
                    Err(_elapsed) => {
                        sender_filter.async_drop_stream().await;
                        return Err(IpcError::Timeout { what });
                    }
                };

                Ok(spawn_subscription(
                    &inner_clone,
                    SpawnSubSpec {
                        conn,
                        rules: vec![owned_rule],
                        streams: vec![stream],
                        sender_filter,
                        mode: SubMode::General,
                        capacity,
                        what,
                        watched_name: None,
                    },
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
                    SpawnSubSpec {
                        conn,
                        rules: vec![owned_rule],
                        streams: vec![stream],
                        sender_filter: SenderFilter::BusDaemon,
                        mode: SubMode::WatchName {
                            name: target_name.clone(),
                        },
                        capacity,
                        what: "dbus",
                        watched_name: Some(target_name),
                    },
                ))
            },
            outer_deadline,
        )
        .map_err(|e| map_run_error(e, "dbus"))?
}
