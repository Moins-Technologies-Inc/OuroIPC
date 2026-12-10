//! Module-side endpoints for `spawn` p2p ([`P2pModuleEndpoint`]) and `session-bus`
//! ([`SessionBusModuleEndpoint`]) transports (CORE-007 Slice 4, acceptance 12).

use std::collections::HashMap;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use ouro_runtime::time::timeout as rt_timeout;
use ouro_runtime::{Exec, RunError};
use zbus::OwnedVariant;

use crate::conn::check_reentrancy;
use crate::error::{map_run_error, map_zbus_error};
use crate::module::iface::{Module1, ModuleHandler};
use crate::module::{
    MODULE_HOST1_IFACE, MODULE_HOST1_PATH, MODULE1_IFACE, MODULE1_PATH, module_bus_name,
};
use crate::{Bus, BusLabel, CallOpts, IpcConfig, IpcError, NameGuard, NameMode, Served, Version};

/// Module-side p2p endpoint serving [`Module1`] and invoking [`crate::module::ModuleHost1`] on
/// the host.
pub struct P2pModuleEndpoint {
    exec: Exec,
    conn: zbus::Connection,
    cfg: IpcConfig,
}

impl std::fmt::Debug for P2pModuleEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("P2pModuleEndpoint")
            .field("closed", &self.conn.is_closed())
            .finish_non_exhaustive()
    }
}

impl P2pModuleEndpoint {
    /// Connect as the p2p client side over `stream` and export `module` at `/tech/moins/Ouro/Module`.
    pub fn connect<H: ModuleHandler>(
        exec: &Exec,
        stream: UnixStream,
        module: Module1<H>,
        cfg: &IpcConfig,
    ) -> Result<Self, IpcError> {
        check_reentrancy("module")?;
        let connect_deadline = Duration::from_millis(u64::from(*cfg.connect_timeout_ms()));
        let outer = connect_deadline.saturating_add(Duration::from_millis(250));
        let conn = exec
            .run(
                async move {
                    let builder = zbus::connection::Builder::unix_stream(stream)
                        .p2p()
                        .serve_at(MODULE1_PATH, module);
                    rt_timeout(connect_deadline, builder.build())
                        .await
                        .map_err(|err| {
                            tracing::debug!(target: "ouro_ipc", error = %err, "p2p module connect timed out");
                            IpcError::Timeout { what: "module" }
                        })?
                        .map_err(|e| {
                            map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                        })
                },
                outer,
            )
            .map_err(|e| map_run_error(e, "module"))??;

        Ok(Self {
            exec: exec.clone(),
            conn,
            cfg: cfg.clone(),
        })
    }

    /// Export `module` at `/tech/moins/Ouro/Module` on an already-handshaked p2p
    /// [`zbus::Connection`].
    pub fn from_connection<H: ModuleHandler>(
        exec: &Exec,
        conn: zbus::Connection,
        module: Module1<H>,
        cfg: &IpcConfig,
    ) -> Result<Self, IpcError> {
        check_reentrancy("module")?;
        let c = conn.clone();
        let timeout = Duration::from_millis(u64::from(*cfg.method_timeout_ms()));
        exec.run(
            async move {
                c.object_server()
                    .at(MODULE1_PATH, module)
                    .await
                    .map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                    })?;
                Ok::<(), IpcError>(())
            },
            timeout,
        )
        .map_err(|e| map_run_error(e, "module"))??;

        Ok(Self {
            exec: exec.clone(),
            conn,
            cfg: cfg.clone(),
        })
    }

    /// Underlying p2p [`zbus::Connection`].
    #[must_use]
    pub fn connection(&self) -> &zbus::Connection {
        &self.conn
    }

    /// Emit `tech.moins.Ouro.Module1.ViewChanged(seq)` to the host.
    pub fn emit_view_changed(&self, seq: u64) -> Result<(), IpcError> {
        check_reentrancy("module")?;
        let c = self.conn.clone();
        let timeout = Duration::from_millis(u64::from(*self.cfg.method_timeout_ms()));
        self.exec
            .run(
                async move {
                    c.emit_signal(
                        None::<&str>,
                        MODULE1_PATH,
                        MODULE1_IFACE,
                        "ViewChanged",
                        &(seq,),
                    )
                    .await
                    .map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                    })
                },
                timeout,
            )
            .map_err(|e| map_run_error(e, "module"))?
    }

    /// Emit `tech.moins.Ouro.Module1.Notice(level, text)` to the host.
    pub fn emit_notice(&self, level: u32, text: &str) -> Result<(), IpcError> {
        check_reentrancy("module")?;
        let c = self.conn.clone();
        let owned = text.to_owned();
        let timeout = Duration::from_millis(u64::from(*self.cfg.method_timeout_ms()));
        self.exec
            .run(
                async move {
                    c.emit_signal(
                        None::<&str>,
                        MODULE1_PATH,
                        MODULE1_IFACE,
                        "Notice",
                        &(level, owned),
                    )
                    .await
                    .map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE1_IFACE))
                    })
                },
                timeout,
            )
            .map_err(|e| map_run_error(e, "module"))?
    }

    fn call_host<B, R>(&self, member: &str, body: &B, opts: CallOpts) -> Result<R, IpcError>
    where
        B: serde::Serialize + zbus::Type + Sync,
        R: serde::de::DeserializeOwned + zbus::Type + Send + 'static,
    {
        check_reentrancy("module")?;
        let deadline = opts.resolve_timeout(&self.cfg);
        let c = self.conn.clone();
        let owned_body = crate::conn::OwnedBody::from_body(body, "module", BusLabel::Address)?;
        let member_owned = member.to_owned();
        self.exec
            .run(
                async move {
                    let msg = c
                        .call_method(
                            None::<&str>,
                            MODULE_HOST1_PATH,
                            Some(MODULE_HOST1_IFACE),
                            member_owned.as_str(),
                            &owned_body,
                        )
                        .await
                        .map_err(|e| {
                            map_zbus_error(
                                &e,
                                "module",
                                BusLabel::Address,
                                Some(MODULE_HOST1_IFACE),
                            )
                        })?;
                    msg.body().deserialize::<R>().map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Address, Some(MODULE_HOST1_IFACE))
                    })
                },
                deadline,
            )
            .map_err(|e| map_run_error(e, "module"))?
    }

    /// Invoke `ModuleHost1.OpenPage(page)` on the host.
    pub fn open_page(&self, page: &str, opts: CallOpts) -> Result<(), IpcError> {
        self.call_host("OpenPage", &(page,), opts)
    }

    /// Invoke `ModuleHost1.RequestAttention()` on the host.
    pub fn request_attention(&self, opts: CallOpts) -> Result<(), IpcError> {
        self.call_host("RequestAttention", &(), opts)
    }

    /// Invoke `ModuleHost1.HostInfo()` on the host.
    pub fn host_info(&self, opts: CallOpts) -> Result<HashMap<String, OwnedVariant>, IpcError> {
        self.call_host("HostInfo", &(), opts)
    }

    /// Return `true` if the p2p connection has closed (host exited/crashed).
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.conn.is_closed()
    }

    /// Block up to `timeout` waiting for p2p EOF (`Ok(true)` if closed, `Ok(false)` on timeout).
    pub fn wait_closed(&self, timeout: Duration) -> Result<bool, IpcError> {
        check_reentrancy("module")?;
        if self.conn.is_closed() {
            return Ok(true);
        }
        let c = self.conn.clone();
        match self.exec.run(async move { c.closed().await }, timeout) {
            Ok(()) => Ok(true),
            Err(RunError::Timeout) => Ok(false),
            Err(other) => Err(map_run_error(other, "module")),
        }
    }
}

/// Module-side `session-bus` endpoint owning `tech.moins.Ouro.Module.<id>` and serving [`Module1`].
pub struct SessionBusModuleEndpoint {
    bus: Bus,
    bus_name: String,
    _name_guard: NameGuard,
    served: Served,
}

impl std::fmt::Debug for SessionBusModuleEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionBusModuleEndpoint")
            .field("bus_name", &self.bus_name)
            .finish_non_exhaustive()
    }
}

impl SessionBusModuleEndpoint {
    /// Export `module` at `/tech/moins/Ouro/Module` and claim `tech.moins.Ouro.Module.<id>` on
    /// `bus`.
    pub fn serve<H: ModuleHandler>(
        bus: &Bus,
        module_id: &str,
        module: Module1<H>,
    ) -> Result<Self, IpcError> {
        let bus_name = module_bus_name(module_id)?;
        let served = bus.serve(MODULE1_PATH, module, Version::new(1, 0, &[]))?;
        let name_guard = bus.own_name(&bus_name, NameMode::Unique)?;
        Ok(Self {
            bus: bus.clone(),
            bus_name,
            _name_guard: name_guard,
            served,
        })
    }

    /// Well-known bus name owned by this module (`tech.moins.Ouro.Module.<id>`).
    #[must_use]
    pub fn bus_name(&self) -> &str {
        &self.bus_name
    }

    /// Emit `tech.moins.Ouro.Module1.ViewChanged(seq)` on the session bus.
    pub fn emit_view_changed(&self, seq: u64) -> Result<(), IpcError> {
        check_reentrancy("module")?;
        let c = self.served.connection().clone();
        let timeout = Duration::from_millis(u64::from(*self.bus.config().method_timeout_ms()));
        self.bus
            .exec()
            .run(
                async move {
                    c.emit_signal(
                        None::<&str>,
                        MODULE1_PATH,
                        MODULE1_IFACE,
                        "ViewChanged",
                        &(seq,),
                    )
                    .await
                    .map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Session, Some(MODULE1_IFACE))
                    })
                },
                timeout,
            )
            .map_err(|e| map_run_error(e, "module"))?
    }

    /// Emit `tech.moins.Ouro.Module1.Notice(level, text)` on the session bus.
    pub fn emit_notice(&self, level: u32, text: &str) -> Result<(), IpcError> {
        check_reentrancy("module")?;
        let c = self.served.connection().clone();
        let owned = text.to_owned();
        let timeout = Duration::from_millis(u64::from(*self.bus.config().method_timeout_ms()));
        self.bus
            .exec()
            .run(
                async move {
                    c.emit_signal(
                        None::<&str>,
                        MODULE1_PATH,
                        MODULE1_IFACE,
                        "Notice",
                        &(level, owned),
                    )
                    .await
                    .map_err(|e| {
                        map_zbus_error(&e, "module", BusLabel::Session, Some(MODULE1_IFACE))
                    })
                },
                timeout,
            )
            .map_err(|e| map_run_error(e, "module"))?
    }
}
