//! Validated D-Bus call target (`dest`, `path`, `iface`, and static `what` label).

use ouro_runtime::error::Trace;
use zbus::ObjectPath;
use zbus::names::{BusName, InterfaceName, MemberName};

use crate::IpcError;

/// Borrowed D-Bus call target.
///
/// `what` is a static subsystem label (e.g. `"network"`, `"power"`) included in [`IpcError`]
/// display strings and `perf_span!` fields.
///
/// ```
/// use ouro_ipc::Target;
///
/// let target = Target {
///     dest: "org.freedesktop.DBus",
///     path: "/org/freedesktop/DBus",
///     iface: "org.freedesktop.DBus",
///     what: "dbus",
/// };
/// assert!(target.validate().is_ok());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target<'a> {
    /// Well-known or unique D-Bus destination name.
    pub dest: &'a str,
    /// D-Bus object path (e.g. `"/org/freedesktop/NetworkManager"`).
    pub path: &'a str,
    /// D-Bus interface name (e.g. `"org.freedesktop.NetworkManager"`).
    pub iface: &'a str,
    /// Static subsystem label for user-facing errors and tracing spans.
    pub what: &'static str,
}

impl Target<'_> {
    /// Validate that `dest`, `path`, and `iface` are syntactically valid D-Bus names.
    pub fn validate(&self) -> Result<(), IpcError> {
        if BusName::try_from(self.dest).is_err() {
            return Err(IpcError::InvalidTarget {
                what: self.what,
                field: "dest",
                trace: Trace::capture(),
            });
        }
        if ObjectPath::try_from(self.path).is_err() {
            return Err(IpcError::InvalidTarget {
                what: self.what,
                field: "path",
                trace: Trace::capture(),
            });
        }
        if InterfaceName::try_from(self.iface).is_err() {
            return Err(IpcError::InvalidTarget {
                what: self.what,
                field: "iface",
                trace: Trace::capture(),
            });
        }
        Ok(())
    }

    pub(crate) fn is_unique_name(&self) -> bool {
        self.dest.starts_with(':')
    }
}

pub(crate) fn validate_member(member: &str, what: &'static str) -> Result<(), IpcError> {
    if MemberName::try_from(member).is_err() {
        return Err(IpcError::InvalidTarget {
            what,
            field: "member",
            trace: Trace::capture(),
        });
    }
    Ok(())
}

pub(crate) fn validate_bus_name(name: &str, what: &'static str) -> Result<(), IpcError> {
    if BusName::try_from(name).is_err() {
        return Err(IpcError::InvalidTarget {
            what,
            field: "dest",
            trace: Trace::capture(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_target_passes() {
        let t = Target {
            dest: "org.freedesktop.DBus",
            path: "/org/freedesktop/DBus",
            iface: "org.freedesktop.DBus",
            what: "dbus",
        };
        assert!(t.validate().is_ok());
    }

    #[test]
    fn invalid_target_fields_rejected() {
        let bad_dest = Target {
            dest: "not a bus name",
            path: "/a",
            iface: "org.test.Iface",
            what: "t",
        };
        assert!(matches!(
            bad_dest.validate(),
            Err(IpcError::InvalidTarget { field: "dest", .. })
        ));

        let bad_path = Target {
            dest: "org.test.Svc",
            path: "relative/path",
            iface: "org.test.Iface",
            what: "t",
        };
        assert!(matches!(
            bad_path.validate(),
            Err(IpcError::InvalidTarget { field: "path", .. })
        ));

        let bad_iface = Target {
            dest: "org.test.Svc",
            path: "/a",
            iface: "bad",
            what: "t",
        };
        assert!(matches!(
            bad_iface.validate(),
            Err(IpcError::InvalidTarget { field: "iface", .. })
        ));
    }
}
