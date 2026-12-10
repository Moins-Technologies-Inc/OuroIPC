//! D-Bus connection, synchronous client/service facade, versioned Ouro interfaces, and R19
//! origin enforcement for OuroCore (`ouro-ipc`, CORE-007).
//!
//! All D-Bus connections run on the process-wide [`ouro_runtime::Exec`] executor (ruling R1, D5),
//! every outgoing message carries `NO_AUTO_START` (ruling R7), idempotent reads retry up to
//! `ipc.read_retries` while non-idempotent calls and property writes never auto-retry (E15),
//! blocking calls from async worker threads fail fast with [`IpcError::Reentrant`] (ruling R10),
//! and forwarded/module handlers run under [`Origin`] markers refusing privileged and
//! interactive-auth actions before R10 (ruling R19).

#![forbid(unsafe_code)]
#![doc(test(attr(forbid(unsafe_code))))]

mod app;
mod bus;
mod call;
mod caller;
mod config;
mod conn;
mod debug;
mod error;
mod macros;
pub mod module;
mod name;
pub mod portal;
pub mod r19;
mod serve;
mod sub;
mod target;

pub use app::{
    APP1_IFACE, APP1_PATH, App1, CommandLine, CommandReply, Instance, PrimaryGuard,
    decode_command_line, single_instance,
};
pub use bus::{ACTIVATABLE, Activation, Bus, BusKind, Props};
pub use call::{CallOpts, CallTimeout};
pub use caller::{Caller, caller, caller_async};
pub use config::{AppIpcConfig, IpcConfig};
pub use debug::{DEBUG1_IFACE, DEBUG1_PATH, Debug1, DebugHooks, TimingRow};
pub use error::{BusLabel, IpcError, ServiceUnknownReason, map_fdo_error, map_zbus_error};
pub use module::{
    MODULE_HOST1_IFACE, MODULE_HOST1_PATH, MODULE1_IFACE, MODULE1_PATH, Module1, ModuleHandler,
    ModuleHost1, ModuleHostHandler,
};
pub use name::{NameEvent, NameGuard, NameMode, NameState};
pub use r19::{Origin, current_origin};
pub use serve::{BusyGuard, BusyHandle, META1_IFACE, MetaVersions, Served, Version};
pub use sub::{Event, Match, SubOpts, Subscription};
pub use target::Target;
