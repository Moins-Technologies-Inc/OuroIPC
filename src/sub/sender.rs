//! Client-side well-known `sender` filtering in wire receive order (F1).
//!
//! `zbus::MessageStream::for_match_rule` skips matching well-known `sender` names client-side
//! because D-Bus signals always carry the sender's unique name (`:1.x`) in the header. On a
//! shared R1 [`crate::Bus`] connection, we track each well-known sender via a companion
//! `NameOwnerChanged` stream registered before `GetNameOwner` (`NO_AUTO_START`) and advance the
//! tracked [`OwnedUniqueName`] in wire order via [`zbus::message::Message::recv_position`].

use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use zbus::names::OwnedUniqueName;
use zbus::proxy::MethodFlags;
use zbus::{AsyncDrop, MessageStream, OwnedMatchRule};

use crate::IpcError;
use crate::conn::{CallSpec, DBUS_DEST, DBUS_IFACE, DBUS_PATH, call_uncached};
use crate::sub::Match;

/// Return `true` when a D-Bus error specifically means the requested well-known name has no owner.
pub(crate) fn is_name_not_owned_error(err: &zbus::Error) -> bool {
    match err {
        zbus::Error::MethodError(name, _, _) => matches!(
            name.as_str(),
            "org.freedesktop.DBus.Error.NameHasNoOwner"
                | "org.freedesktop.DBus.Error.ServiceUnknown"
        ),
        zbus::Error::FDO(fdo_err) => matches!(
            fdo_err.as_ref(),
            zbus::fdo::Error::NameHasNoOwner(_) | zbus::fdo::Error::ServiceUnknown(_)
        ),
        _ => false,
    }
}

/// Build the companion `org.freedesktop.DBus.NameOwnerChanged` match rule for `well_known`.
pub(crate) fn name_owner_changed_rule(
    well_known: &str,
    what: &'static str,
) -> Result<OwnedMatchRule, IpcError> {
    Match::signal()
        .sender(DBUS_DEST)
        .path(DBUS_PATH)
        .interface(DBUS_IFACE)
        .member("NameOwnerChanged")
        .arg0(well_known)
        .to_owned_match_rule(what)
}

/// Query `org.freedesktop.DBus.GetNameOwner` with `NO_AUTO_START`.
///
/// Returns `Ok(None)` when the bus replies with `NameHasNoOwner` or `ServiceUnknown`, and
/// propagates timeouts (`Err(Err(()))`) or other zbus errors (`Err(Ok(err))`).
pub(crate) async fn get_name_owner_once(
    conn: &zbus::Connection,
    name: &str,
    deadline: Duration,
) -> Result<Option<OwnedUniqueName>, Result<zbus::Error, ()>> {
    let spec = CallSpec {
        dest: DBUS_DEST,
        path: DBUS_PATH,
        iface: DBUS_IFACE,
        method: "GetNameOwner",
        flags: MethodFlags::NO_AUTO_START,
        deadline,
    };
    match call_uncached::<(&str,), String>(conn, &spec, &(name,)).await {
        Ok(owner_str) => Ok(OwnedUniqueName::try_from(owner_str).ok()),
        Err(Ok(ref err)) if is_name_not_owned_error(err) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Tracked state for a well-known D-Bus sender name.
pub(crate) struct WellKnownSender {
    pub(crate) name: String,
    pub(crate) owner: Option<OwnedUniqueName>,
    pub(crate) owner_stream: Option<MessageStream>,
    pub(crate) pending_owner_msg: Option<zbus::message::Message>,
}

/// Outcome of polling the companion `NameOwnerChanged` stream when signal streams are idle.
pub(crate) enum IdleOwnerPoll {
    /// A new `NameOwnerChanged` message was buffered into `pending_owner_msg`; re-poll signal
    /// streams once before applying so earlier-wire signals are never matched against a newer
    /// owner.
    Buffered,
    /// Companion stream returned an error or ended (`None`).
    Closed(Option<zbus::Error>),
}

/// Client-side sender filter for one [`crate::Subscription`] pump.
pub(crate) enum SenderFilter {
    /// No sender restriction.
    None,
    /// Only signals emitted by the bus daemon (`org.freedesktop.DBus`).
    BusDaemon,
    /// Only signals emitted by one exact unique name (`:1.x`).
    Unique(OwnedUniqueName),
    /// Only signals emitted by the current unique-name owner of `name`, tracked in wire order.
    WellKnown(Box<WellKnownSender>),
}

impl SenderFilter {
    /// Well-known sender name to re-track after reconnect, if any.
    pub(crate) fn well_known_name(&self) -> Option<String> {
        match self {
            Self::WellKnown(wk) => Some(wk.name.clone()),
            Self::None | Self::BusDaemon | Self::Unique(_) => None,
        }
    }

    /// Gracefully `async_drop` the companion `NameOwnerChanged` stream, if present.
    pub(crate) async fn async_drop_stream(&mut self) {
        if let Self::WellKnown(wk) = self {
            wk.pending_owner_msg = None;
            if let Some(stream) = wk.owner_stream.take() {
                stream.async_drop().await;
            }
        }
    }

    /// Install a freshly re-registered companion stream and re-seeded owner after reconnect.
    pub(crate) fn rebind(
        &mut self,
        new_owner_stream: Option<MessageStream>,
        initial_owner: Option<OwnedUniqueName>,
    ) {
        if let Self::WellKnown(wk) = self {
            wk.owner = initial_owner;
            wk.owner_stream = new_owner_stream;
            wk.pending_owner_msg = None;
        }
    }

    /// Advance tracked ownership for all `NameOwnerChanged` messages received strictly before
    /// `sig_pos` on the wire, leaving any later `NameOwnerChanged` buffered in `pending_owner_msg`.
    pub(crate) fn advance_to_signal_pos(
        &mut self,
        sig_pos: zbus::message::Sequence,
    ) -> Result<(), Option<zbus::Error>> {
        let Self::WellKnown(wk) = self else {
            return Ok(());
        };
        let WellKnownSender {
            name,
            owner,
            owner_stream,
            pending_owner_msg,
        } = wk.as_mut();

        let noop = Waker::noop();
        let mut cx = Context::from_waker(noop);
        loop {
            if pending_owner_msg.is_none() {
                let Some(stream) = owner_stream.as_mut() else {
                    break;
                };
                match Pin::new(stream).poll_next(&mut cx) {
                    Poll::Ready(Some(Ok(msg))) => *pending_owner_msg = Some(msg),
                    Poll::Ready(Some(Err(err))) => return Err(Some(err)),
                    Poll::Ready(None) => return Err(None),
                    Poll::Pending => break,
                }
            }
            let should_apply = pending_owner_msg
                .as_ref()
                .is_some_and(|msg| msg.recv_position() < sig_pos);
            if should_apply {
                if let Some(msg) = pending_owner_msg.take() {
                    apply_owner_msg(name, owner, &msg);
                }
            } else {
                break;
            }
        }
        Ok(())
    }

    /// Poll the companion `NameOwnerChanged` stream when all signal streams are `Poll::Pending`.
    ///
    /// A newly received `NameOwnerChanged` message is stored in `pending_owner_msg` and returns
    /// [`IdleOwnerPoll::Buffered`] so the caller re-polls all signal streams once before applying,
    /// preventing a multi-worker wire-order race where an earlier signal arrived after the
    /// previous signal-stream poll.
    pub(crate) fn poll_when_signals_idle(&mut self, cx: &mut Context<'_>) -> Poll<IdleOwnerPoll> {
        let Self::WellKnown(wk) = self else {
            return Poll::Pending;
        };
        let WellKnownSender {
            name,
            owner,
            owner_stream,
            pending_owner_msg,
        } = wk.as_mut();

        if let Some(msg) = pending_owner_msg.take() {
            apply_owner_msg(name, owner, &msg);
        }

        let Some(stream) = owner_stream.as_mut() else {
            return Poll::Pending;
        };

        match Pin::new(stream).poll_next(cx) {
            Poll::Ready(Some(Ok(msg))) => {
                *pending_owner_msg = Some(msg);
                Poll::Ready(IdleOwnerPoll::Buffered)
            }
            Poll::Ready(Some(Err(err))) => Poll::Ready(IdleOwnerPoll::Closed(Some(err))),
            Poll::Ready(None) => Poll::Ready(IdleOwnerPoll::Closed(None)),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Return `true` if `msg`'s D-Bus header sender matches this filter.
    pub(crate) fn matches_sender(&self, msg: &zbus::message::Message) -> bool {
        let hdr = msg.header();
        let sender = hdr.sender().map(|s| s.as_str());
        match self {
            Self::None => true,
            Self::BusDaemon => sender == Some(DBUS_DEST),
            Self::Unique(expected) => sender == Some(expected.as_str()),
            Self::WellKnown(wk) => match (sender, wk.owner.as_ref()) {
                (Some(actual), Some(expected)) => actual == expected.as_str(),
                _ => false,
            },
        }
    }
}

fn apply_owner_msg(
    expected_name: &str,
    owner: &mut Option<OwnedUniqueName>,
    msg: &zbus::message::Message,
) {
    let hdr = msg.header();
    if hdr.sender().map(|s| s.as_str()) != Some(DBUS_DEST)
        || hdr.interface().map(|i| i.as_str()) != Some(DBUS_IFACE)
        || hdr.member().map(|m| m.as_str()) != Some("NameOwnerChanged")
    {
        return;
    }
    let Ok((changed_name, _old_owner, new_owner)) =
        msg.body().deserialize::<(String, String, String)>()
    else {
        return;
    };
    if changed_name != expected_name {
        return;
    }
    *owner = if new_owner.is_empty() {
        None
    } else {
        OwnedUniqueName::try_from(new_owner).ok()
    };
    tracing::trace!(
        target: "ouro_ipc",
        name = %expected_name,
        owner = owner.as_ref().map(|o| o.as_str()).unwrap_or(""),
        "well-known sender filter updated"
    );
}
