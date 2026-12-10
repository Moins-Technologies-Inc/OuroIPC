//! Host-side module client (`ModuleClient`), `SpawnSocketPair`, and `ModuleEvent` for `spawn`
//! (p2p over `socketpair` + fd 3 `OURO_MODULE_FD=3`) and `session-bus` (trusted modules only)
//! transports (CORE-007 Slice 4, acceptance 12, S6).

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ouro_runtime::error::Trace;
use ouro_runtime::time::timeout as rt_timeout;
use ouro_runtime::{Exec, FdMap, ProcessSpec, RunError};
use tokio::sync::{Mutex, mpsc};
use zbus::{Guid, MessageStream, OwnedVariant};

use crate::conn::check_reentrancy;
use crate::error::{map_run_error, map_zbus_error};
use crate::module::iface::{HelloReply, InvokeReply, ModuleHost1};
use crate::module::view::{RawViewNode, ViewCache, ViewNode, ViewTree, decode_view_nodes};
use crate::module::{
    MODULE_HOST1_IFACE, MODULE_HOST1_PATH, MODULE1_IFACE, MODULE1_PATH, ModuleTransportKind,
    OURO_MODULE_FD_ENV, OURO_MODULE_FD_NUM, module_bus_name,
};
use crate::{
    Bus, BusLabel, CallOpts, Event, IpcConfig, IpcError, Match, SubOpts, Subscription, Target,
};

/// Anonymous Unix `socketpair` prepared for spawning a module with fd 3 (`OURO_MODULE_FD=3`).
///
/// ```
/// use ouro_ipc::module::SpawnSocketPair;
///
/// let pair = SpawnSocketPair::create().expect("socketpair");
/// let (_host_stream, _child_fd) = pair.into_parts();
/// ```
#[derive(Debug)]
pub struct SpawnSocketPair {
    host_stream: UnixStream,
    child_fd: OwnedFd,
}

impl SpawnSocketPair {
    /// Create a connected anonymous Unix `socketpair` for a `spawn`-transport module.
    pub fn create() -> Result<Self, IpcError> {
        let (host_stream, child_stream) = UnixStream::pair().map_err(|err| IpcError::Io {
            what: "module",
            kind: err.kind(),
            trace: Trace::capture(),
        })?;
        Ok(Self {
            host_stream,
            child_fd: OwnedFd::from(child_stream),
        })
    }

    /// Consume the pair into `(host_stream, child_fd)`.
    #[must_use]
    pub fn into_parts(self) -> (UnixStream, OwnedFd) {
        (self.host_stream, self.child_fd)
    }

    /// Attach `child_fd` to `spec` as inherited fd 3 and set `OURO_MODULE_FD=3`, returning
    /// `(host_stream, updated_spec)`.
    ///
    /// ```
    /// use ouro_ipc::module::SpawnSocketPair;
    /// use ouro_runtime::ProcessSpec;
    ///
    /// let pair = SpawnSocketPair::create().expect("socketpair");
    /// let (_host_stream, _spec) = pair.attach_to_spec(ProcessSpec::new("/usr/bin/true"));
    /// ```
    #[must_use]
    pub fn attach_to_spec(self, spec: ProcessSpec) -> (UnixStream, ProcessSpec) {
        let updated = spec
            .fd(FdMap {
                fd: self.child_fd,
                target: OURO_MODULE_FD_NUM,
            })
            .env(OURO_MODULE_FD_ENV, "3");
        (self.host_stream, updated)
    }
}

/// Asynchronous event emitted by a module (`Module1` signals or peer EOF).
///
/// ```
/// use ouro_ipc::module::ModuleEvent;
///
/// assert_ne!(ModuleEvent::ViewChanged { seq: 1 }, ModuleEvent::Closed);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModuleEvent {
    /// `tech.moins.Ouro.Module1.ViewChanged(seq)` signal (no view payload).
    ViewChanged {
        /// New view sequence number to fetch via `View(since)`.
        seq: u64,
    },
    /// `tech.moins.Ouro.Module1.Notice(level, text)` signal.
    Notice {
        /// Notice severity level.
        level: u32,
        /// Short notice text.
        text: String,
    },
    /// Underlying p2p connection reached EOF (peer exited or crashed).
    Closed,
}

enum ClientTransport {
    P2p {
        exec: Exec,
        conn: zbus::Connection,
        cfg: IpcConfig,
        events: Arc<Mutex<mpsc::Receiver<ModuleEvent>>>,
    },
    SessionBus {
        bus: Bus,
        bus_name: String,
        sub: Subscription,
    },
}

/// Synchronous host-side client for an external module over either `spawn` (p2p) or `session-bus`.
pub struct ModuleClient {
    module_id: String,
    transport: ClientTransport,
}

impl std::fmt::Debug for ModuleClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModuleClient")
            .field("module_id", &self.module_id)
            .field("transport", &self.transport_kind())
            .finish_non_exhaustive()
    }
}

fn spawn_p2p_event_pump(
    exec: &Exec,
    conn: &zbus::Connection,
    queue_cap: usize,
) -> Arc<Mutex<mpsc::Receiver<ModuleEvent>>> {
    let (tx, rx) = mpsc::channel(queue_cap.max(16));
    let pump_conn = conn.clone();
    drop(exec.async_spawn("ipc.module.p2p_events", async move {
        use futures_core::Stream;
        use std::future::poll_fn;
        use std::pin::Pin;

        let mut stream = MessageStream::from(pump_conn);
        loop {
            let next = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
            match next {
                Some(Ok(msg)) => {
                    if let Some(ev) = decode_module_signal(&msg)
                        && tx.try_send(ev).is_err()
                    {
                        tracing::warn!(
                            target: "ouro_ipc",
                            "p2p module event queue full; dropping event"
                        );
                    }
                }
                Some(Err(_)) | None => {
                    if let Err(err) = tx.try_send(ModuleEvent::Closed) {
                        tracing::debug!(target: "ouro_ipc", error = %err, "p2p closed event dropped: receiver gone");
                    }
                    break;
                }
            }
        }
    }));
    Arc::new(Mutex::new(rx))
}

fn decode_module_signal(msg: &zbus::message::Message) -> Option<ModuleEvent> {
    if msg.message_type() != zbus::message::Type::Signal {
        return None;
    }
    let hdr = msg.header();
    if hdr.interface().map(|i| i.as_str()) != Some(MODULE1_IFACE) {
        return None;
    }
    match hdr.member().map(|m| m.as_str()) {
        Some("ViewChanged") => msg
            .body()
            .deserialize::<u64>()
            .ok()
            .map(|seq| ModuleEvent::ViewChanged { seq }),
        Some("Notice") => msg
            .body()
            .deserialize::<(u32, String)>()
            .ok()
            .map(|(level, text)| ModuleEvent::Notice { level, text }),
        _ => None,
    }
}

impl ModuleClient {
    /// Establish a host-side p2p D-Bus server connection over `stream` (`Guid::generate()`,
    /// `spawn` transport), optionally exporting [`ModuleHost1`] at `/tech/moins/Ouro/ModuleHost`.
    ///
    /// ```no_run
    /// use ouro_ipc::IpcConfig;
    /// use ouro_ipc::module::{ModuleClient, SpawnSocketPair};
    ///
    /// # fn demo(ex: &ouro_runtime::Exec) -> Result<(), ouro_ipc::IpcError> {
    /// let (host_stream, _child_fd) = SpawnSocketPair::create()?.into_parts();
    /// let _client = ModuleClient::connect_p2p(ex, "demo", host_stream, &IpcConfig::default(), None)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn connect_p2p(
        exec: &Exec,
        module_id: impl Into<String>,
        stream: UnixStream,
        cfg: &IpcConfig,
        host: Option<ModuleHost1>,
    ) -> Result<Self, IpcError> {
        check_reentrancy("module")?;
        let module_id = module_id.into();
        let guid = Guid::generate();
        let connect_deadline = Duration::from_millis(u64::from(*cfg.connect_timeout_ms()));
        let outer = connect_deadline.saturating_add(Duration::from_millis(250));

        let conn = exec
            .run(
                async move {
                    let mut builder = zbus::connection::Builder::unix_stream(stream)
                        .server(guid)
                        .p2p();
                    if let Some(host_iface) = host {
                        builder = builder.serve_at(MODULE_HOST1_PATH, host_iface);
                    }
                    rt_timeout(connect_deadline, builder.build())
                        .await
                        .map_err(|err| {
                            tracing::debug!(target: "ouro_ipc", error = %err, "p2p host connect timed out");
                            IpcError::Timeout { what: "module" }
                        })?
                        .map_err(|e| {
                            map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                        })
                },
                outer,
            )
            .map_err(|e| map_run_error(e, "module"))??;

        let queue_cap = usize::try_from(*cfg.subscription_queue()).unwrap_or(256);
        let events = spawn_p2p_event_pump(exec, &conn, queue_cap);
        tracing::info!(
            target: "ouro_ipc",
            module = %module_id,
            transport = "spawn",
            "module transport established"
        );
        Ok(Self {
            module_id,
            transport: ClientTransport::P2p {
                exec: exec.clone(),
                conn,
                cfg: cfg.clone(),
                events,
            },
        })
    }

    /// Wrap an already-handshaked p2p [`zbus::Connection`] (for example from
    /// `ouro_test::dbus::p2p_pair`), optionally exporting [`ModuleHost1`] on it.
    pub fn from_p2p_connection(
        exec: &Exec,
        module_id: impl Into<String>,
        conn: zbus::Connection,
        cfg: &IpcConfig,
        host: Option<ModuleHost1>,
    ) -> Result<Self, IpcError> {
        check_reentrancy("module")?;
        let module_id = module_id.into();
        if let Some(host_iface) = host {
            let c = conn.clone();
            let timeout = Duration::from_millis(u64::from(*cfg.method_timeout_ms()));
            exec.run(
                async move {
                    c.object_server()
                        .at(MODULE_HOST1_PATH, host_iface)
                        .await
                        .map_err(|e| {
                            map_zbus_error(
                                &e,
                                "module",
                                BusLabel::Address,
                                Some(MODULE_HOST1_IFACE),
                            )
                        })?;
                    Ok::<(), IpcError>(())
                },
                timeout,
            )
            .map_err(|e| map_run_error(e, "module"))??;
        }
        let queue_cap = usize::try_from(*cfg.subscription_queue()).unwrap_or(256);
        let events = spawn_p2p_event_pump(exec, &conn, queue_cap);
        tracing::info!(
            target: "ouro_ipc",
            module = %module_id,
            transport = "spawn",
            "module transport established"
        );
        Ok(Self {
            module_id,
            transport: ClientTransport::P2p {
                exec: exec.clone(),
                conn,
                cfg: cfg.clone(),
                events,
            },
        })
    }

    /// Connect to a trusted `session-bus` module owning `tech.moins.Ouro.Module.<id>`.
    ///
    /// Because same-UID on the session bus is not an identity boundary (CORE-007 S6),
    /// `module_id` MUST appear in `trusted_modules`; untrusted IDs are refused with
    /// [`IpcError::Denied`].
    pub fn connect_session_bus(
        bus: &Bus,
        module_id: &str,
        trusted_modules: &[&str],
    ) -> Result<Self, IpcError> {
        if !trusted_modules.contains(&module_id) {
            tracing::warn!(
                target: "ouro_ipc",
                module = module_id,
                transport = "session-bus",
                "refused session-bus transport for untrusted module (S6)"
            );
            return Err(IpcError::Denied {
                what: "module",
                trace: Trace::capture(),
            });
        }
        let bus_name = module_bus_name(module_id)?;
        let sub = bus.subscribe(
            Match {
                sender: Some(bus_name.as_str()),
                path: Some(MODULE1_PATH),
                interface: Some(MODULE1_IFACE),
                ..Match::default()
            },
            SubOpts::default(),
        )?;
        tracing::info!(
            target: "ouro_ipc",
            module = module_id,
            transport = "session-bus",
            name = %bus_name,
            "module transport established"
        );
        Ok(Self {
            module_id: module_id.to_owned(),
            transport: ClientTransport::SessionBus {
                bus: bus.clone(),
                bus_name,
                sub,
            },
        })
    }

    /// Transport kind backing this client.
    #[must_use]
    pub fn transport_kind(&self) -> ModuleTransportKind {
        match &self.transport {
            ClientTransport::P2p { .. } => ModuleTransportKind::Spawn,
            ClientTransport::SessionBus { .. } => ModuleTransportKind::SessionBus,
        }
    }

    /// Module identifier associated with this client.
    #[must_use]
    pub fn module_id(&self) -> &str {
        &self.module_id
    }

    /// Underlying p2p [`zbus::Connection`], if this client uses the `spawn` p2p transport.
    #[must_use]
    pub fn connection(&self) -> Option<&zbus::Connection> {
        match &self.transport {
            ClientTransport::P2p { conn, .. } => Some(conn),
            ClientTransport::SessionBus { .. } => None,
        }
    }

    fn max_arg_bytes(&self) -> u32 {
        match &self.transport {
            ClientTransport::P2p { cfg, .. } => *cfg.max_arg_bytes(),
            ClientTransport::SessionBus { bus, .. } => *bus.config().max_arg_bytes(),
        }
    }

    fn call_module<B, R>(&self, member: &str, body: &B, opts: CallOpts) -> Result<R, IpcError>
    where
        B: serde::Serialize + zbus::Type + Sync,
        R: serde::de::DeserializeOwned + zbus::Type + Send + 'static,
    {
        match &self.transport {
            ClientTransport::P2p {
                exec, conn, cfg, ..
            } => {
                check_reentrancy("module")?;
                let deadline = opts.resolve_timeout(cfg);
                let c = conn.clone();
                let owned_body =
                    crate::conn::OwnedBody::from_body(body, "module", BusLabel::Address)?;
                let member_owned = member.to_owned();
                exec.run(
                    async move {
                        let msg = c
                            .call_method(
                                None::<&str>,
                                MODULE1_PATH,
                                Some(MODULE1_IFACE),
                                member_owned.as_str(),
                                &owned_body,
                            )
                            .await
                            .map_err(|e| {
                                map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                            })?;
                        msg.body().deserialize::<R>().map_err(|e| {
                            map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                        })
                    },
                    deadline,
                )
                .map_err(|e| map_run_error(e, "module"))?
            }
            ClientTransport::SessionBus { bus, bus_name, .. } => {
                let target = Target {
                    dest: bus_name.as_str(),
                    path: MODULE1_PATH,
                    iface: MODULE1_IFACE,
                    what: "module",
                };
                bus.call(&target, member, body, opts)
            }
        }
    }

    /// Perform the `Module1.Hello` handshake and verify major version compatibility.
    ///
    /// Returns [`IpcError::VersionMismatch`] if the module's reported major version differs from
    /// `host_api.0`.
    pub fn hello(
        &self,
        host_api: (u16, u16),
        granted: &[&str],
        options: HashMap<String, OwnedVariant>,
        opts: CallOpts,
    ) -> Result<HelloReply, IpcError> {
        let granted_owned: Vec<String> = granted.iter().map(|s| (*s).to_owned()).collect();
        let (module_api, manifest): ((u16, u16), HashMap<String, OwnedVariant>) =
            self.call_module("Hello", &(host_api, granted_owned, options), opts)?;
        if module_api.0 != host_api.0 {
            tracing::warn!(
                target: "ouro_ipc",
                iface = MODULE1_IFACE,
                ours = host_api.0,
                theirs = module_api.0,
                module = %self.module_id,
                "module Hello major version mismatch"
            );
            return Err(IpcError::VersionMismatch {
                what: "module",
                iface: MODULE1_IFACE.to_owned(),
                trace: Trace::capture(),
            });
        }
        Ok(HelloReply {
            module_api,
            manifest,
        })
    }

    /// Fetch and validate `Module1.View(since)` against `ipc.max_arg_bytes`.
    pub fn view(&self, since: u64, opts: CallOpts) -> Result<(u64, Vec<ViewNode>), IpcError> {
        let (seq, raw): (u64, Vec<RawViewNode>) = self.call_module("View", &(since,), opts)?;
        let nodes = decode_view_nodes(raw, self.max_arg_bytes())?;
        Ok((seq, nodes))
    }

    /// Fetch `Module1.View(cache.seq())` and apply it through `cache`, preserving the last good
    /// tree if the module returns a malformed or oversized view.
    pub fn view_cached<'a>(
        &self,
        cache: &'a mut ViewCache,
        opts: CallOpts,
    ) -> Result<&'a ViewTree, IpcError> {
        let since = cache.seq();
        let (seq, raw): (u64, Vec<RawViewNode>) = self.call_module("View", &(since,), opts)?;
        cache.apply(seq, raw, self.max_arg_bytes())
    }

    /// Invoke `Module1.Invoke(node, action, args)`.
    pub fn invoke(
        &self,
        node: u32,
        action: &str,
        args: HashMap<String, OwnedVariant>,
        opts: CallOpts,
    ) -> Result<InvokeReply, IpcError> {
        let (status, message): (u32, String) =
            self.call_module("Invoke", &(node, action, args), opts)?;
        Ok(InvokeReply { status, message })
    }

    /// Invoke `Module1.Configure(values)`.
    pub fn configure(
        &self,
        values: HashMap<String, OwnedVariant>,
        opts: CallOpts,
    ) -> Result<(), IpcError> {
        self.call_module("Configure", &(values,), opts)
    }

    /// Invoke `Module1.Stop()`.
    pub fn stop(&self, opts: CallOpts) -> Result<(), IpcError> {
        self.call_module("Stop", &(), opts)
    }

    /// Wait up to `timeout` for the next [`ModuleEvent`] (`ViewChanged`, `Notice`, or `Closed`).
    pub fn recv_event(&self, timeout: Duration) -> Result<Option<ModuleEvent>, IpcError> {
        match &self.transport {
            ClientTransport::P2p { exec, events, .. } => {
                check_reentrancy("module")?;
                let rx = Arc::clone(events);
                match exec.run(
                    async move {
                        let mut guard = rx.lock().await;
                        guard.recv().await
                    },
                    timeout,
                ) {
                    Ok(Some(ev)) => Ok(Some(ev)),
                    Ok(None) => Ok(Some(ModuleEvent::Closed)),
                    Err(RunError::Timeout) => Ok(None),
                    Err(other) => Err(map_run_error(other, "module")),
                }
            }
            ClientTransport::SessionBus { sub, .. } => {
                let deadline = Instant::now() + timeout;
                loop {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Ok(None);
                    }
                    match sub.recv_timeout(remaining)? {
                        Some(Event::Signal(msg)) => {
                            if let Some(ev) = decode_module_signal(&msg) {
                                return Ok(Some(ev));
                            }
                        }
                        Some(_) => {}
                        None => return Ok(None),
                    }
                }
            }
        }
    }

    /// Return `true` if the underlying p2p connection has reached EOF / closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        match &self.transport {
            ClientTransport::P2p { conn, .. } => conn.is_closed(),
            ClientTransport::SessionBus { .. } => false,
        }
    }

    /// Block up to `timeout` waiting for p2p EOF / peer disconnect (`Ok(true)` if closed,
    /// `Ok(false)` on timeout).
    pub fn wait_closed(&self, timeout: Duration) -> Result<bool, IpcError> {
        match &self.transport {
            ClientTransport::P2p { exec, conn, .. } => {
                check_reentrancy("module")?;
                if conn.is_closed() {
                    return Ok(true);
                }
                let c = conn.clone();
                match exec.run(async move { c.closed().await }, timeout) {
                    Ok(()) => Ok(true),
                    Err(RunError::Timeout) => Ok(false),
                    Err(other) => Err(map_run_error(other, "module")),
                }
            }
            ClientTransport::SessionBus { bus, bus_name, .. } => Ok(!bus.name_has_owner(bus_name)?),
        }
    }
}
