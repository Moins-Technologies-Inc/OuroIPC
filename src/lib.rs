//! D-Bus connection, synchronous client facade, configuration, and typed errors for OuroCore
//! (`ouro-ipc`, CORE-007 Slice 1).
//!
//! All D-Bus connections run on the process-wide [`ouro_runtime::Exec`] executor (ruling R1, D5),
//! every outgoing message carries `NO_AUTO_START` (ruling R7), idempotent reads retry up to
//! `ipc.read_retries` while non-idempotent calls and property writes never auto-retry (E15), and
//! blocking calls from async worker threads fail fast with [`IpcError::Reentrant`] (ruling R10).

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

mod bus;
mod call;
mod config;
mod conn;
mod error;
mod macros;
mod target;

pub use bus::{ACTIVATABLE, Activation, Bus, BusKind, Props};
pub use call::{CallOpts, CallTimeout};
pub use config::{AppIpcConfig, IpcConfig};
pub use error::{BusLabel, IpcError, ServiceUnknownReason, map_fdo_error, map_zbus_error};
pub use target::Target;

/// Internal re-exports used by [`sync_client!`]; not part of the semver contract.
#[doc(hidden)]
pub mod __private {
    pub use ouro_runtime::perf_span;
    pub use zbus;
}
