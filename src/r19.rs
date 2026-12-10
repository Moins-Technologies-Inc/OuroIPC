//! R19 privileged-call origin enforcement (`Origin`, `current_origin`, `r19::register`).
//!
//! Handlers for forwarded command lines (`App1.CommandLine` on `Exec::blocking`) and external
//! modules (`ModuleHost1` on per-module bounded `Exec::serial`) execute under a thread-local
//! [`Origin`] marker installed by a drop guard. While the marker is active:
//!
//! - Every call to [`PRIVILEGED_DEST`] (`tech.moins.Ouro.Privileged`) is refused with
//!   [`IpcError::ForwardedPrivileged`] unless the destination has a registered read-only allow
//!   list via [`register`] containing that member.
//! - Acting members (`Apply`, `CancelJob`) are **always** hard-denied at call time and rejected
//!   from registration with [`IpcError::R19Conflict`] (F30).
//! - Any call with [`CallOpts::interactive`] (`ALLOW_INTERACTIVE_AUTH`), any unique-name
//!   destination (`:1.N`), any [`crate::Bus::with`] call, and any [`crate::Bus::start_service`]
//!   call is refused with [`IpcError::ForwardedPrivileged`].
//! - R19 is checked **before** R10 (`ouro_runtime::on_async_worker()`), so even a marked handler
//!   entering `Exec::block_on_local` receives [`IpcError::ForwardedPrivileged`] (R3-m1, R75-1).

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::sync::{OnceLock, RwLock};

use ouro_runtime::error::Trace;
use zbus::names::BusName;

use crate::{CallOpts, IpcError};

/// Acting members of `tech.moins.Ouro.Privileged` that are unconditionally hard-denied under
/// `Origin::Forwarded` or `Origin::Module` regardless of any `r19::register` call (F30).
pub(crate) const HARD_DENIED_MEMBERS: &[&str] = &["Apply", "CancelJob"];

/// Execution origin of the code currently running on this thread (R19).
///
/// Defaults to [`Origin::Local`]. `ouro-ipc` sets [`Origin::Forwarded`] around
/// `App1.CommandLine` blocking jobs and [`Origin::Module`] around `ModuleHost1` jobs using an
/// RAII drop guard so the marker never spans an `.await` and always resets on panic.
///
/// ```
/// use ouro_ipc::{Origin, current_origin};
///
/// assert_eq!(current_origin(), Origin::Local);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Normal in-process UI, CLI, or background work.
    Local,
    /// Running inside a forwarded `App1.CommandLine` handler (`single_instance`).
    Forwarded,
    /// Running inside an external module's `ModuleHost1` handler.
    Module,
}

thread_local! {
    static CURRENT_ORIGIN: Cell<Origin> = const { Cell::new(Origin::Local) };
}

/// Return the [`Origin`] currently active on this thread.
///
/// ```
/// use ouro_ipc::{Origin, current_origin};
///
/// assert_eq!(current_origin(), Origin::Local);
/// ```
#[must_use]
pub fn current_origin() -> Origin {
    CURRENT_ORIGIN.with(Cell::get)
}

/// RAII drop guard restoring the previous thread-local [`Origin`] on exit or unwind.
pub(crate) struct OriginGuard {
    previous: Origin,
}

impl Drop for OriginGuard {
    fn drop(&mut self) {
        CURRENT_ORIGIN.with(|cell| cell.set(self.previous));
    }
}

/// Set `origin` on the current thread until the returned [`OriginGuard`] is dropped.
pub(crate) fn enter_origin(origin: Origin) -> OriginGuard {
    let previous = CURRENT_ORIGIN.with(|cell| cell.replace(origin));
    OriginGuard { previous }
}

fn registry() -> &'static RwLock<HashMap<&'static str, BTreeSet<&'static str>>> {
    static REGISTRY: OnceLock<RwLock<HashMap<&'static str, BTreeSet<&'static str>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Well-known D-Bus name of the privileged helper guarded by R19.
pub const PRIVILEGED_DEST: &str = "tech.moins.Ouro.Privileged";

/// Register the read-only member allow-list callable on `dest` under [`Origin::Forwarded`] or
/// [`Origin::Module`].
///
/// - First registration per `dest` wins; re-registering an identical set is idempotent.
/// - Re-registering a different member set returns [`IpcError::R19Conflict`].
/// - Attempting to include a hard-denied acting member (`Apply`, `CancelJob`) returns
///   [`IpcError::R19Conflict`] (F30).
///
/// ```
/// use ouro_ipc::{IpcError, r19};
///
/// let res = r19::register("tech.moins.Test.DocR19", &["Apply"]);
/// assert!(matches!(res, Err(IpcError::R19Conflict { .. })));
/// ```
pub fn register(
    dest: &'static str,
    read_only_members: &'static [&'static str],
) -> Result<(), IpcError> {
    if BusName::try_from(dest).is_err() {
        return Err(IpcError::InvalidTarget {
            what: "r19",
            field: "dest",
            trace: Trace::capture(),
        });
    }

    for &member in read_only_members {
        if HARD_DENIED_MEMBERS.contains(&member) {
            let trace = Trace::capture();
            tracing::error!(
                target: "ouro_ipc",
                dest,
                member,
                "refused R19 registration containing hard-denied acting member (F30)"
            );
            return Err(IpcError::R19Conflict { dest, trace });
        }
    }

    let new_set: BTreeSet<&'static str> = read_only_members.iter().copied().collect();
    let mut guard = registry()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(existing) = guard.get(dest) {
        if *existing == new_set {
            return Ok(());
        }
        let trace = Trace::capture();
        tracing::error!(
            target: "ouro_ipc",
            dest,
            "conflicting R19 allow-list registration (first registration kept)"
        );
        return Err(IpcError::R19Conflict { dest, trace });
    }
    guard.insert(dest, new_set);
    Ok(())
}

/// Enforce R19 on a client method/property call before R10 reentrancy checks.
pub(crate) fn check_r19_call(
    dest: &str,
    member: &str,
    opts: CallOpts,
    what: &'static str,
    mutating: bool,
) -> Result<(), IpcError> {
    let origin = current_origin();
    if origin == Origin::Local {
        return Ok(());
    }

    if opts.interactive_auth {
        tracing::error!(
            target: "ouro_ipc",
            what,
            dest,
            member,
            ?origin,
            "R19 refused interactive-auth call under non-local origin"
        );
        return Err(IpcError::ForwardedPrivileged { what });
    }

    if dest.starts_with(':') {
        tracing::error!(
            target: "ouro_ipc",
            what,
            dest,
            member,
            ?origin,
            "R19 refused unique-name destination under non-local origin"
        );
        return Err(IpcError::ForwardedPrivileged { what });
    }

    let is_privileged_dest = dest == PRIVILEGED_DEST;
    let reg_guard = registry()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let registered_entry = reg_guard.get(dest);

    if !is_privileged_dest && registered_entry.is_none() {
        return Ok(());
    }

    if mutating || HARD_DENIED_MEMBERS.contains(&member) {
        tracing::error!(
            target: "ouro_ipc",
            what,
            dest,
            member,
            ?origin,
            "R19 hard-denied acting/mutating privileged call under non-local origin"
        );
        return Err(IpcError::ForwardedPrivileged { what });
    }

    match registered_entry {
        Some(allowed) if allowed.contains(member) => Ok(()),
        _ => {
            tracing::error!(
                target: "ouro_ipc",
                what,
                dest,
                member,
                ?origin,
                "R19 refused unregistered or non-read-only privileged member"
            );
            Err(IpcError::ForwardedPrivileged { what })
        }
    }
}

/// Enforce R19 on `Bus::with` (unconditionally refused under non-local origin).
pub(crate) fn check_r19_with(what: &'static str) -> Result<(), IpcError> {
    let origin = current_origin();
    if origin != Origin::Local {
        tracing::error!(
            target: "ouro_ipc",
            what,
            ?origin,
            "R19 refused Bus::with under non-local origin"
        );
        return Err(IpcError::ForwardedPrivileged { what });
    }
    Ok(())
}

/// Enforce R19 on `Bus::start_service` (always refused under non-local origin).
pub(crate) fn check_r19_start_service(name: &str, what: &'static str) -> Result<(), IpcError> {
    let origin = current_origin();
    if origin != Origin::Local {
        tracing::error!(
            target: "ouro_ipc",
            what,
            name,
            ?origin,
            "R19 refused start_service under non-local origin"
        );
        return Err(IpcError::ForwardedPrivileged { what });
    }
    Ok(())
}

/// Combined client-path guard enforcing R19 **before** R10 (`is_async_worker`).
pub(crate) fn check_client_guards(
    dest: &str,
    member: &str,
    opts: CallOpts,
    what: &'static str,
    mutating: bool,
    is_async_worker: bool,
) -> Result<(), IpcError> {
    check_r19_call(dest, member, opts, what, mutating)?;
    if is_async_worker {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r19_precedes_r10_when_marker_set_and_on_async_worker() {
        for origin in [Origin::Forwarded, Origin::Module] {
            let _guard = enter_origin(origin);
            let res_apply = check_client_guards(
                PRIVILEGED_DEST,
                "Apply",
                CallOpts::DEFAULT,
                "privileged",
                false,
                true,
            );
            assert!(
                matches!(res_apply, Err(IpcError::ForwardedPrivileged { .. })),
                "R19 must precede R10 for {origin:?}, got {res_apply:?}"
            );

            let res_cancel = check_client_guards(
                PRIVILEGED_DEST,
                "CancelJob",
                CallOpts::DEFAULT,
                "privileged",
                false,
                true,
            );
            assert!(matches!(
                res_cancel,
                Err(IpcError::ForwardedPrivileged { .. })
            ));

            let res_interactive = check_client_guards(
                "org.freedesktop.systemd1",
                "RestartUnit",
                CallOpts::interactive(),
                "systemd",
                false,
                true,
            );
            assert!(matches!(
                res_interactive,
                Err(IpcError::ForwardedPrivileged { .. })
            ));
        }

        // Under Origin::Local, is_async_worker == true yields R10 Reentrant.
        assert_eq!(current_origin(), Origin::Local);
        let res_local = check_client_guards(
            PRIVILEGED_DEST,
            "Apply",
            CallOpts::DEFAULT,
            "privileged",
            false,
            true,
        );
        assert!(matches!(res_local, Err(IpcError::Reentrant { .. })));
    }

    #[test]
    fn origin_guard_restores_on_drop_and_unwind() {
        assert_eq!(current_origin(), Origin::Local);
        let res = std::panic::catch_unwind(|| {
            let _g = enter_origin(Origin::Module);
            assert_eq!(current_origin(), Origin::Module);
            panic!("unwind test");
        });
        assert!(res.is_err());
        assert_eq!(current_origin(), Origin::Local);
    }

    #[test]
    fn r19_register_rejects_hard_denied_and_conflicts() {
        let dest = "tech.moins.Test.UnitR19";
        assert!(matches!(
            register(dest, &["Apply"]),
            Err(IpcError::R19Conflict { .. })
        ));
        assert!(matches!(
            register(dest, &["CancelJob"]),
            Err(IpcError::R19Conflict { .. })
        ));
        register(dest, &["Query", "Plan"]).expect("first register");
        register(dest, &["Plan", "Query"]).expect("same set is idempotent");
        assert!(matches!(
            register(dest, &["Query"]),
            Err(IpcError::R19Conflict { .. })
        ));

        let _g = enter_origin(Origin::Module);
        assert!(check_r19_call(dest, "Query", CallOpts::DEFAULT, "t", false).is_ok());
        assert!(matches!(
            check_r19_call(dest, "Other", CallOpts::DEFAULT, "t", false),
            Err(IpcError::ForwardedPrivileged { .. })
        ));
        assert!(matches!(
            check_r19_call(dest, "Apply", CallOpts::DEFAULT, "t", false),
            Err(IpcError::ForwardedPrivileged { .. })
        ));
    }

    #[test]
    fn r19_call_time_hard_deny_blocks_apply_and_cancel_even_if_present_in_registry() {
        let dest = "tech.moins.Test.DirectHardDeny";
        {
            let mut guard = registry()
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut set = BTreeSet::new();
            set.insert("Apply");
            set.insert("CancelJob");
            set.insert("Query");
            guard.insert(dest, set);
        }

        for origin in [Origin::Forwarded, Origin::Module] {
            let _g = enter_origin(origin);
            assert!(check_r19_call(dest, "Query", CallOpts::DEFAULT, "t", false).is_ok());
            assert!(matches!(
                check_r19_call(dest, "Apply", CallOpts::DEFAULT, "t", false),
                Err(IpcError::ForwardedPrivileged { .. })
            ));
            assert!(matches!(
                check_r19_call(dest, "CancelJob", CallOpts::DEFAULT, "t", false),
                Err(IpcError::ForwardedPrivileged { .. })
            ));
        }
    }
}
