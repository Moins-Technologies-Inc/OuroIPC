//! Single desktop appearance portal client (`org.freedesktop.portal.Settings`; CORE-007
//! acceptance 15, R7).
//!
//! Reads `color-scheme`, `contrast`, and `reduced-motion` from `org.freedesktop.appearance`
//! without ever activating the portal (`NameHasOwner` + `NO_AUTO_START`), supporting both
//! interface v2 (`ReadOne`) and v1 (`Read` double-variant fallback).

use ouro_runtime::error::Trace;
use zbus::OwnedVariant;

use crate::{Bus, CallOpts, IpcError, Match, ServiceUnknownReason, SubOpts, Subscription, Target};

const PORTAL_DEST: &str = "org.freedesktop.portal.Desktop";
const PORTAL_PATH: &str = "/org/freedesktop/portal/desktop";
const PORTAL_IFACE: &str = "org.freedesktop.portal.Settings";
const APPEARANCE_NS: &str = "org.freedesktop.appearance";
const PORTAL_NOT_FOUND: &str = "org.freedesktop.portal.Error.NotFound";

const PORTAL_TARGET: Target<'static> = Target {
    dest: PORTAL_DEST,
    path: PORTAL_PATH,
    iface: PORTAL_IFACE,
    what: "portal",
};

/// Raw `org.freedesktop.appearance` portal values (mapping to `ouro-theme` lives in `ouro-ui`).
///
/// - `color_scheme`: `0` = no preference, `1` = prefer dark, `2` = prefer light
/// - `contrast`: `0` = normal, `1` = high
/// - `reduced_motion`: `0` = no preference, `1` = reduced
///
/// ```
/// use ouro_ipc::portal::Appearance;
///
/// let app = Appearance::default();
/// assert_eq!(app.color_scheme, 0);
/// assert_eq!(app.contrast, 0);
/// assert_eq!(app.reduced_motion, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Appearance {
    /// Preferred colour scheme (`0` no preference, `1` prefer dark, `2` prefer light).
    pub color_scheme: u32,
    /// Preferred contrast (`0` normal, `1` high).
    pub contrast: u32,
    /// Reduced motion preference (`0` no preference, `1` reduced).
    pub reduced_motion: u32,
}

fn read_setting_u32(bus: &Bus, version: u32, key: &str) -> Result<u32, IpcError> {
    let method = if version >= 2 { "ReadOne" } else { "Read" };
    let raw: OwnedVariant = match bus.call(
        &PORTAL_TARGET,
        method,
        &(APPEARANCE_NS, key),
        CallOpts::DEFAULT,
    ) {
        Ok(v) => v,
        Err(IpcError::Remote { ref name, .. }) if name == PORTAL_NOT_FOUND => {
            tracing::debug!(
                target: "ouro_ipc",
                key,
                "portal appearance key not found; defaulting to 0"
            );
            return Ok(0);
        }
        Err(err) => return Err(err),
    };

    let value_variant: zbus::Variant<'static> = if version >= 2 {
        zbus::Variant::from(raw)
    } else {
        // v1 Settings.Read wraps the setting value in an extra outer Variant layer.
        match zbus::Variant::from(raw) {
            zbus::Variant::Variant(inner) => *inner,
            _ => {
                return Err(IpcError::BadReply {
                    what: "portal",
                    trace: Trace::capture(),
                });
            }
        }
    };

    u32::try_from(value_variant).map_err(|err| {
        tracing::debug!(
            target: "ouro_ipc",
            key,
            error = %err,
            "unexpected portal appearance value type"
        );
        IpcError::BadReply {
            what: "portal",
            trace: Trace::capture(),
        }
    })
}

const fn normalize_color_scheme(raw: u32) -> u32 {
    match raw {
        0..=2 => raw,
        _ => 0,
    }
}

const fn normalize_binary(raw: u32) -> u32 {
    match raw {
        0 | 1 => raw,
        _ => 0,
    }
}

/// Read current desktop appearance settings from `org.freedesktop.portal.Settings` (R7).
///
/// Checks `NameHasOwner` first and never activates the portal (`ServiceUnknown` if absent).
/// Missing keys and unknown enum values default to `0`.
///
/// ```no_run
/// use ouro_ipc::portal::read_appearance;
/// use ouro_ipc::{Bus, BusKind, IpcConfig};
///
/// # fn demo(ex: &ouro_runtime::Exec) -> Result<(), ouro_ipc::IpcError> {
/// let bus = Bus::connect(ex, BusKind::Session, &IpcConfig::default())?;
/// let app = read_appearance(&bus)?;
/// assert!(app.color_scheme <= 2);
/// # Ok(())
/// # }
/// ```
pub fn read_appearance(bus: &Bus) -> Result<Appearance, IpcError> {
    if !bus.name_has_owner(PORTAL_DEST)? {
        return Err(IpcError::ServiceUnknown {
            what: "portal",
            reason: ServiceUnknownReason::NotRunning,
        });
    }

    let version: u32 = bus.get_prop(&PORTAL_TARGET, "version")?;
    let color_scheme = normalize_color_scheme(read_setting_u32(bus, version, "color-scheme")?);
    let contrast = normalize_binary(read_setting_u32(bus, version, "contrast")?);
    let reduced_motion = normalize_binary(read_setting_u32(bus, version, "reduced-motion")?);

    tracing::debug!(
        target: "ouro_ipc",
        color_scheme,
        contrast,
        reduced_motion,
        "portal values read"
    );

    Ok(Appearance {
        color_scheme,
        contrast,
        reduced_motion,
    })
}

/// Subscribe to `org.freedesktop.portal.Settings.SettingChanged` signals for
/// `org.freedesktop.appearance` (never activates the portal).
///
/// ```no_run
/// use ouro_ipc::portal::watch_appearance;
/// use ouro_ipc::{Bus, BusKind, IpcConfig};
///
/// # fn demo(ex: &ouro_runtime::Exec) -> Result<(), ouro_ipc::IpcError> {
/// let bus = Bus::connect(ex, BusKind::Session, &IpcConfig::default())?;
/// let _sub = watch_appearance(&bus)?;
/// # Ok(())
/// # }
/// ```
pub fn watch_appearance(bus: &Bus) -> Result<Subscription, IpcError> {
    let rule = Match::signal()
        .sender(PORTAL_DEST)
        .interface(PORTAL_IFACE)
        .member("SettingChanged")
        .arg0(APPEARANCE_NS);
    bus.subscribe(
        rule,
        SubOpts {
            queue_capacity: None,
            what: "portal",
        },
    )
}
