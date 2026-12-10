//! External-module wire protocol (`tech.moins.Ouro.Module1`, `tech.moins.Ouro.ModuleHost1`),
//! `spawn` p2p and `session-bus` transports, bounded per-module `Exec::serial` R19 dispatch,
//! and validated `View` flat-list codec (CORE-007 Slice 4, acceptances 10, 12, 17, F22).

mod client;
mod endpoint;
mod iface;
mod view;

use ouro_runtime::error::Trace;
use zbus::names::WellKnownName;

use crate::IpcError;

pub use client::{ModuleClient, ModuleEvent, SpawnSocketPair};
pub use endpoint::{P2pModuleEndpoint, SessionBusModuleEndpoint};
pub use iface::{
    HelloReply, HelloRequest, InvokeReply, Module1, ModuleHandler, ModuleHost1, ModuleHostHandler,
};
pub use view::{RawViewNode, ViewCache, ViewNode, ViewTree, decode_view_nodes, encode_view_nodes};

/// D-Bus interface name exported by an external module (`tech.moins.Ouro.Module1`).
pub const MODULE1_IFACE: &str = "tech.moins.Ouro.Module1";
/// D-Bus object path where [`MODULE1_IFACE`] is exported (`/tech/moins/Ouro/Module`).
pub const MODULE1_PATH: &str = "/tech/moins/Ouro/Module";

/// D-Bus interface name exported by the host over p2p (`tech.moins.Ouro.ModuleHost1`).
pub const MODULE_HOST1_IFACE: &str = "tech.moins.Ouro.ModuleHost1";
/// D-Bus object path where [`MODULE_HOST1_IFACE`] is exported (`/tech/moins/Ouro/ModuleHost`).
pub const MODULE_HOST1_PATH: &str = "/tech/moins/Ouro/ModuleHost";

/// Well-known bus name prefix for trusted `session-bus` modules.
pub const MODULE_BUS_PREFIX: &str = "tech.moins.Ouro.Module.";

/// Environment variable naming the inherited p2p socket descriptor (`3`) for `spawn` modules.
pub const OURO_MODULE_FD_ENV: &str = "OURO_MODULE_FD";
/// Inherited file descriptor number (`3`) for `spawn` p2p modules.
pub const OURO_MODULE_FD_NUM: i32 = 3;

/// Current major wire API version for `Module1` / `ModuleHost1`.
pub const MODULE_API_MAJOR: u16 = 1;
/// Current minor wire API version for `Module1` / `ModuleHost1`.
pub const MODULE_API_MINOR: u16 = 0;

/// Transport selected for an external module connection.
///
/// ```
/// use ouro_ipc::module::ModuleTransportKind;
///
/// assert_ne!(ModuleTransportKind::Spawn, ModuleTransportKind::SessionBus);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModuleTransportKind {
    /// Peer-to-peer D-Bus over an anonymous Unix `socketpair` inherited on fd 3.
    Spawn,
    /// Well-known session-bus name `tech.moins.Ouro.Module.<id>` (trusted modules only).
    SessionBus,
}

/// Construct and validate the well-known bus name `tech.moins.Ouro.Module.<id>` for a trusted
/// `session-bus` module.
///
/// `module_id` must be a single valid D-Bus bus-name element (no `.` or `/`, non-empty,
/// ASCII alphanumeric or `_`/`-`, and not starting with a digit).
///
/// ```
/// use ouro_ipc::module::module_bus_name;
///
/// assert_eq!(
///     module_bus_name("OuroLink").expect("valid id"),
///     "tech.moins.Ouro.Module.OuroLink"
/// );
/// assert!(module_bus_name("bad.id").is_err());
/// assert!(module_bus_name("1bad").is_err());
/// ```
pub fn module_bus_name(module_id: &str) -> Result<String, IpcError> {
    if module_id.is_empty()
        || module_id.contains('.')
        || module_id.contains('/')
        || module_id.as_bytes().first().is_some_and(u8::is_ascii_digit)
    {
        return Err(IpcError::InvalidTarget {
            what: "module",
            field: "module_id",
            trace: Trace::capture(),
        });
    }
    let candidate = format!("{MODULE_BUS_PREFIX}{module_id}");
    if WellKnownName::try_from(candidate.as_str()).is_err() {
        return Err(IpcError::InvalidTarget {
            what: "module",
            field: "module_id",
            trace: Trace::capture(),
        });
    }
    Ok(candidate)
}
