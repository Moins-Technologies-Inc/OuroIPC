//! D-Bus wire interfaces `tech.moins.Ouro.Module1` and `tech.moins.Ouro.ModuleHost1` with
//! bounded per-module `Exec::serial` R19 dispatch (CORE-007 Slice 4, acceptances 10, 12, 17, F22).

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use ouro_runtime::{Batch, Exec, SendError, Serial};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use tracing::Instrument;
use zbus::{OwnedVariant, interface};

use crate::module::view::{RawViewNode, ViewNode, encode_view_nodes, variant_wire_len};
use crate::module::{MODULE_HOST1_IFACE, MODULE1_IFACE};
use crate::r19::{Origin, enter_origin};

/// Decoded arguments of `tech.moins.Ouro.Module1.Hello`.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::HelloRequest;
///
/// let req = HelloRequest {
///     host_api: (1, 0),
///     granted: vec!["notifications".to_owned()],
///     options: HashMap::new(),
/// };
/// assert_eq!(req.host_api, (1, 0));
/// ```
#[derive(Debug, Clone)]
pub struct HelloRequest {
    /// Host `(major, minor)` wire API version.
    pub host_api: (u16, u16),
    /// Capability names granted to the module by the host.
    pub granted: Vec<String>,
    /// Growable `a{sv}` options dictionary (unknown keys ignored).
    pub options: HashMap<String, OwnedVariant>,
}

/// Reply returned by `tech.moins.Ouro.Module1.Hello`.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::HelloReply;
///
/// let reply = HelloReply {
///     module_api: (1, 0),
///     manifest: HashMap::new(),
/// };
/// assert_eq!(reply.module_api, (1, 0));
/// ```
#[derive(Debug, Clone)]
pub struct HelloReply {
    /// Module `(major, minor)` wire API version.
    pub module_api: (u16, u16),
    /// Module manifest metadata (`a{sv}`).
    pub manifest: HashMap<String, OwnedVariant>,
}

/// Reply returned by `tech.moins.Ouro.Module1.Invoke`.
///
/// ```
/// use ouro_ipc::module::InvokeReply;
///
/// let reply = InvokeReply { status: 0, message: "ok".to_owned() };
/// assert_eq!(reply.status, 0);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvokeReply {
    /// Status code (`0` = ok, non-zero = module-defined failure).
    pub status: u32,
    /// Short human-readable status message.
    pub message: String,
}

/// Synchronous handler callbacks backing [`Module1`].
///
/// Every method runs on an `Exec::blocking` pool thread so module logic never blocks `ouro-async`.
pub trait ModuleHandler: Send + Sync + 'static {
    /// Handle `Module1.Hello(host_api, granted, options)`.
    fn hello(&self, req: HelloRequest) -> zbus::fdo::Result<HelloReply>;
    /// Handle `Module1.View(since)` returning `(seq, nodes)`.
    fn view(&self, since: u64) -> zbus::fdo::Result<(u64, Vec<ViewNode>)>;
    /// Handle `Module1.Invoke(node, action, args)`.
    fn invoke(
        &self,
        node: u32,
        action: String,
        args: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<InvokeReply>;
    /// Handle `Module1.Configure(values)`.
    fn configure(&self, values: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<()>;
    /// Handle `Module1.Stop()`.
    fn stop(&self) -> zbus::fdo::Result<()>;
}

fn validate_string(
    value: &str,
    max_arg_bytes: u32,
    iface: &'static str,
    member: &'static str,
) -> zbus::fdo::Result<()> {
    let cap = usize::try_from(max_arg_bytes).unwrap_or(65_536);
    if value.len() > cap {
        tracing::warn!(
            target: "ouro_ipc",
            iface,
            member,
            len = value.len(),
            cap,
            "rejected oversized string argument"
        );
        return Err(zbus::fdo::Error::InvalidArgs(
            "argument exceeds ipc.max_arg_bytes".to_owned(),
        ));
    }
    Ok(())
}

fn validate_string_list(
    list: &[String],
    max_arg_bytes: u32,
    iface: &'static str,
    member: &'static str,
) -> zbus::fdo::Result<()> {
    let cap = usize::try_from(max_arg_bytes).unwrap_or(65_536);
    if list.len() > cap {
        return Err(zbus::fdo::Error::InvalidArgs(
            "argument exceeds ipc.max_arg_bytes".to_owned(),
        ));
    }
    let mut total: usize = 0;
    for s in list {
        total = total.saturating_add(s.len());
        if s.len() > cap || total > cap {
            tracing::warn!(
                target: "ouro_ipc",
                iface,
                member,
                total,
                cap,
                "rejected oversized string list argument"
            );
            return Err(zbus::fdo::Error::InvalidArgs(
                "argument exceeds ipc.max_arg_bytes".to_owned(),
            ));
        }
    }
    Ok(())
}

fn validate_variant_map(
    map: &HashMap<String, OwnedVariant>,
    max_arg_bytes: u32,
    iface: &'static str,
    member: &'static str,
) -> zbus::fdo::Result<()> {
    let cap = usize::try_from(max_arg_bytes).unwrap_or(65_536);
    if map.len() > cap {
        return Err(zbus::fdo::Error::InvalidArgs(
            "argument exceeds ipc.max_arg_bytes".to_owned(),
        ));
    }
    let mut total: usize = 0;
    for (k, v) in map {
        if k.len() > cap {
            tracing::warn!(
                target: "ouro_ipc",
                iface,
                member,
                cap,
                "rejected oversized map key"
            );
            return Err(zbus::fdo::Error::InvalidArgs(
                "argument exceeds ipc.max_arg_bytes".to_owned(),
            ));
        }
        let vlen = variant_wire_len(v).map_err(|err| {
            tracing::warn!(target: "ouro_ipc", iface, member, error = %err, "invalid variant value");
            zbus::fdo::Error::InvalidArgs("invalid variant value".to_owned())
        })?;
        total = total.saturating_add(k.len()).saturating_add(vlen);
        if vlen > cap || total > cap {
            tracing::warn!(
                target: "ouro_ipc",
                iface,
                member,
                total,
                cap,
                "rejected oversized a{{sv}} argument"
            );
            return Err(zbus::fdo::Error::InvalidArgs(
                "argument exceeds ipc.max_arg_bytes".to_owned(),
            ));
        }
    }
    Ok(())
}

/// D-Bus service implementing `tech.moins.Ouro.Module1` at `/tech/moins/Ouro/Module`.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::{
///     HelloReply, HelloRequest, InvokeReply, Module1, ModuleHandler, ViewNode,
/// };
/// use zbus::OwnedVariant;
///
/// struct Stub;
/// impl ModuleHandler for Stub {
///     fn hello(&self, _req: HelloRequest) -> zbus::fdo::Result<HelloReply> {
///         Ok(HelloReply { module_api: (1, 0), manifest: HashMap::new() })
///     }
///     fn view(&self, since: u64) -> zbus::fdo::Result<(u64, Vec<ViewNode>)> { Ok((since, vec![])) }
///     fn invoke(&self, _: u32, _: String, _: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<InvokeReply> {
///         Ok(InvokeReply { status: 0, message: String::new() })
///     }
///     fn configure(&self, _: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<()> { Ok(()) }
///     fn stop(&self) -> zbus::fdo::Result<()> { Ok(()) }
/// }
///
/// let rt = ouro_runtime::init(ouro_runtime::AppInfo {
///     name: "mod1-doc", version: "0.1.0", kind: ouro_runtime::AppKind::Test,
/// }).unwrap();
/// let ex = ouro_runtime::exec().unwrap();
/// let _svc = Module1::new(&ex, 65_536, Stub);
/// let _ = rt.shutdown();
/// ```
pub struct Module1<H: ModuleHandler> {
    exec: Exec,
    max_arg_bytes: u32,
    handler: Arc<H>,
}

impl<H: ModuleHandler> Module1<H> {
    /// Construct a [`Module1`] service executing `handler` on `exec`'s blocking pool.
    #[must_use]
    pub fn new(exec: &Exec, max_arg_bytes: u32, handler: H) -> Self {
        Self {
            exec: exec.clone(),
            max_arg_bytes,
            handler: Arc::new(handler),
        }
    }
}

#[interface(name = "tech.moins.Ouro.Module1")]
impl<H: ModuleHandler> Module1<H> {
    async fn hello(
        &self,
        host_api: (u16, u16),
        granted: Vec<String>,
        options: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<((u16, u16), HashMap<String, OwnedVariant>)> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "Hello");
        validate_string_list(&granted, self.max_arg_bytes, MODULE1_IFACE, "Hello")?;
        validate_variant_map(&options, self.max_arg_bytes, MODULE1_IFACE, "Hello")?;

        let handler = Arc::clone(&self.handler);
        let req = HelloRequest {
            host_api,
            granted,
            options,
        };
        let job = self
            .exec
            .blocking("ipc.module.hello", move || handler.hello(req));
        let reply = std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE1_IFACE, error = %err, "Module1 blocking job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })??;
        Ok((reply.module_api, reply.manifest))
    }

    async fn view(&self, since: u64) -> zbus::fdo::Result<(u64, Vec<RawViewNode>)> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "View");
        let handler = Arc::clone(&self.handler);
        let job = self.exec.blocking("ipc.module.view", move || {
            let (seq, nodes) = handler.view(since)?;
            let raw = encode_view_nodes(&nodes)
                .map_err(|err| zbus::fdo::Error::Failed(err.to_string()))?;
            Ok::<(u64, Vec<RawViewNode>), zbus::fdo::Error>((seq, raw))
        });
        std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE1_IFACE, member = "View", error = %err, "Module1.View blocking job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }

    async fn invoke(
        &self,
        node: u32,
        action: String,
        args: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<(u32, String)> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "Invoke");
        validate_string(&action, self.max_arg_bytes, MODULE1_IFACE, "Invoke")?;
        validate_variant_map(&args, self.max_arg_bytes, MODULE1_IFACE, "Invoke")?;

        let handler = Arc::clone(&self.handler);
        let job = self.exec.blocking("ipc.module.invoke", move || {
            handler.invoke(node, action, args)
        });
        let reply = std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE1_IFACE, error = %err, "Module1 blocking job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })??;
        Ok((reply.status, reply.message))
    }

    async fn configure(&self, values: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<()> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "Configure");
        validate_variant_map(&values, self.max_arg_bytes, MODULE1_IFACE, "Configure")?;

        let handler = Arc::clone(&self.handler);
        let job = self
            .exec
            .blocking("ipc.module.configure", move || handler.configure(values));
        std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE1_IFACE, error = %err, "Module1 blocking job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }

    async fn stop(&self) -> zbus::fdo::Result<()> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "Stop");
        let handler = Arc::clone(&self.handler);
        let job = self
            .exec
            .blocking("ipc.module.stop", move || handler.stop());
        std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE1_IFACE, error = %err, "Module1 blocking job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }

    #[zbus(signal)]
    async fn view_changed(
        emitter: &zbus::object_server::SignalEmitter<'_>,
        seq: u64,
    ) -> zbus::Result<()>;

    #[zbus(signal)]
    async fn notice(
        emitter: &zbus::object_server::SignalEmitter<'_>,
        level: u32,
        text: &str,
    ) -> zbus::Result<()>;
}

/// Synchronous host-side callbacks backing [`ModuleHost1`].
///
/// Every method runs on the module's bounded per-module `Exec::serial` queue under the R19
/// [`Origin::Module`] drop guard (never spanning `.await`; F22).
pub trait ModuleHostHandler: Send + Sync + 'static {
    /// Handle `ModuleHost1.OpenPage(page)`.
    fn open_page(&self, page: String) -> zbus::fdo::Result<()>;
    /// Handle `ModuleHost1.RequestAttention()`.
    fn request_attention(&self) -> zbus::fdo::Result<()>;
    /// Handle `ModuleHost1.HostInfo()`.
    fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>>;
}

enum HostOp {
    OpenPage {
        page: String,
        reply: oneshot::Sender<zbus::fdo::Result<()>>,
    },
    RequestAttention {
        reply: oneshot::Sender<zbus::fdo::Result<()>>,
    },
    HostInfo {
        reply: oneshot::Sender<zbus::fdo::Result<HashMap<String, OwnedVariant>>>,
    },
}

struct HostDispatchItem {
    op: HostOp,
    _permit: OwnedSemaphorePermit,
}

impl HostDispatchItem {
    fn run(self, handler: &dyn ModuleHostHandler) {
        match self.op {
            HostOp::OpenPage { page, reply } => {
                if reply.send(handler.open_page(page)).is_err() {
                    tracing::debug!(target: "ouro_ipc", member = "OpenPage", "ModuleHost1 caller dropped before reply");
                }
            }
            HostOp::RequestAttention { reply } => {
                if reply.send(handler.request_attention()).is_err() {
                    tracing::debug!(target: "ouro_ipc", member = "RequestAttention", "ModuleHost1 caller dropped before reply");
                }
            }
            HostOp::HostInfo { reply } => {
                if reply.send(handler.host_info()).is_err() {
                    tracing::debug!(target: "ouro_ipc", member = "HostInfo", "ModuleHost1 caller dropped before reply");
                }
            }
        }
    }
}

/// D-Bus service implementing `tech.moins.Ouro.ModuleHost1` (exported by the host over p2p only).
///
/// Dispatches every incoming method onto a per-module bounded [`Serial`] queue capped at
/// `host_calls_in_flight` (`plugin.host_calls_in_flight`, F22). Excess concurrent calls reply
/// `org.freedesktop.DBus.Error.LimitsExceeded` immediately without exhausting
/// `runtime.blocking_max`. Each dispatched call runs under an RAII [`Origin::Module`] drop guard
/// on the `Exec::serial` pool thread (R19).
///
/// ```
/// use std::collections::HashMap;
/// use std::num::NonZeroUsize;
/// use ouro_ipc::module::{ModuleHost1, ModuleHostHandler};
/// use zbus::OwnedVariant;
///
/// struct StubHost;
/// impl ModuleHostHandler for StubHost {
///     fn open_page(&self, _: String) -> zbus::fdo::Result<()> { Ok(()) }
///     fn request_attention(&self) -> zbus::fdo::Result<()> { Ok(()) }
///     fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> { Ok(HashMap::new()) }
/// }
///
/// let rt = ouro_runtime::init(ouro_runtime::AppInfo {
///     name: "modhost1-doc", version: "0.1.0", kind: ouro_runtime::AppKind::Test,
/// }).unwrap();
/// let ex = ouro_runtime::exec().unwrap();
/// let _host = ModuleHost1::new(&ex, "demo", NonZeroUsize::new(4).unwrap(), 65_536, StubHost);
/// let _ = rt.shutdown();
/// ```
pub struct ModuleHost1 {
    module_id: String,
    max_arg_bytes: u32,
    in_flight: Arc<Semaphore>,
    serial: Serial<HostDispatchItem>,
}

impl ModuleHost1 {
    /// Construct a [`ModuleHost1`] service with a per-module bounded `Exec::serial` queue of
    /// capacity `host_calls_in_flight` (`plugin.host_calls_in_flight`, F22).
    #[must_use]
    pub fn new(
        exec: &Exec,
        module_id: impl Into<String>,
        host_calls_in_flight: NonZeroUsize,
        max_arg_bytes: u32,
        handler: impl ModuleHostHandler,
    ) -> Self {
        let handler: Arc<dyn ModuleHostHandler> = Arc::new(handler);
        let serial = exec.serial(
            "ipc.module_host",
            host_calls_in_flight,
            handler,
            |state, batch: &mut Batch<'_, HostDispatchItem>| {
                for item in batch.drain() {
                    let _origin_guard = enter_origin(Origin::Module);
                    item.run(state.as_ref());
                }
            },
        );
        Self {
            module_id: module_id.into(),
            max_arg_bytes,
            in_flight: Arc::new(Semaphore::new(host_calls_in_flight.get())),
            serial,
        }
    }

    fn enqueue(
        &self,
        member: &'static str,
        make_op: impl FnOnce() -> HostOp,
    ) -> zbus::fdo::Result<()> {
        let Ok(permit) = Arc::clone(&self.in_flight).try_acquire_owned() else {
            tracing::warn!(
                target: "ouro_ipc",
                module = %self.module_id,
                iface = MODULE_HOST1_IFACE,
                member,
                "ModuleHost1 in-flight limit exceeded (F22)"
            );
            return Err(zbus::fdo::Error::LimitsExceeded(
                "module host calls in flight limit exceeded".to_owned(),
            ));
        };

        let item = HostDispatchItem {
            op: make_op(),
            _permit: permit,
        };
        match self.serial.try_send(item) {
            Ok(()) => Ok(()),
            Err(SendError::Full(_)) => {
                tracing::warn!(
                    target: "ouro_ipc",
                    module = %self.module_id,
                    iface = MODULE_HOST1_IFACE,
                    member,
                    "ModuleHost1 serial queue full (F22)"
                );
                Err(zbus::fdo::Error::LimitsExceeded(
                    "module host calls in flight limit exceeded".to_owned(),
                ))
            }
            Err(SendError::Gone(_)) => {
                tracing::error!(
                    target: "ouro_ipc",
                    module = %self.module_id,
                    iface = MODULE_HOST1_IFACE,
                    member,
                    "ModuleHost1 serial queue stopped"
                );
                Err(zbus::fdo::Error::Failed("background job failed".to_owned()))
            }
        }
    }
}

#[interface(name = "tech.moins.Ouro.ModuleHost1")]
impl ModuleHost1 {
    async fn open_page(&self, page: String) -> zbus::fdo::Result<()> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "OpenPage");
        validate_string(&page, self.max_arg_bytes, MODULE_HOST1_IFACE, "OpenPage")?;

        let (tx, rx) = oneshot::channel();
        self.enqueue("OpenPage", || HostOp::OpenPage { page, reply: tx })?;
        rx.instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE_HOST1_IFACE, error = %err, "ModuleHost1 serial job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }

    async fn request_attention(&self) -> zbus::fdo::Result<()> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "RequestAttention");
        let (tx, rx) = oneshot::channel();
        self.enqueue("RequestAttention", || HostOp::RequestAttention {
            reply: tx,
        })?;
        rx.instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE_HOST1_IFACE, error = %err, "ModuleHost1 serial job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }

    async fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "HostInfo");
        let (tx, rx) = oneshot::channel();
        self.enqueue("HostInfo", || HostOp::HostInfo { reply: tx })?;
        rx.instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(target: "ouro_ipc", iface = MODULE_HOST1_IFACE, error = %err, "ModuleHost1 serial job failed");
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?
    }
}
