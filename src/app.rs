//! Single-instance enforcement and CLI forwarding (`tech.moins.Ouro.App1`, `single_instance`;
//! CORE-007 acceptance 11, R19).

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ouro_runtime::error::Trace;
use tracing::Instrument;
use zbus::names::WellKnownName;
use zbus::{OwnedVariant, interface};

use crate::r19::{Origin, enter_origin};
use crate::{Bus, CallOpts, IpcError, NameGuard, NameMode, Served, Target, Version};

/// D-Bus interface name for single-instance application control.
pub const APP1_IFACE: &str = "tech.moins.Ouro.App1";
/// D-Bus object path for [`APP1_IFACE`].
pub const APP1_PATH: &str = "/tech/moins/Ouro/App";

const ALLOWED_ENV_KEYS: &[&str] = &["XDG_ACTIVATION_TOKEN", "WAYLAND_DISPLAY"];

/// Decoded command-line invocation delivered to a primary instance's [`single_instance`] handler.
///
/// ```
/// use std::collections::BTreeMap;
/// use std::ffi::OsString;
/// use std::path::PathBuf;
/// use ouro_ipc::CommandLine;
///
/// let cmd = CommandLine {
///     argv: vec![OsString::from("app")],
///     cwd: PathBuf::from("/tmp"),
///     activation_token: None,
///     env: BTreeMap::new(),
/// };
/// assert_eq!(cmd.argv.len(), 1);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandLine {
    /// Raw OS argument vector forwarded by the secondary instance.
    pub argv: Vec<OsString>,
    /// Working directory of the secondary instance.
    pub cwd: PathBuf,
    /// Optional Wayland/XDG activation token.
    pub activation_token: Option<String>,
    /// Allow-listed environment variables (`XDG_ACTIVATION_TOKEN`, `WAYLAND_DISPLAY`).
    pub env: BTreeMap<String, String>,
}

/// Reply returned by a [`single_instance`] handler to the forwarding secondary process.
///
/// ```
/// use ouro_ipc::CommandReply;
///
/// let reply = CommandReply {
///     exit: 0,
///     stdout: "ok\n".to_owned(),
///     stderr: String::new(),
/// };
/// assert_eq!(reply.exit, 0);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandReply {
    /// Process exit code propagated to the secondary process.
    pub exit: i32,
    /// Standard output text printed by the secondary process.
    pub stdout: String,
    /// Standard error text printed by the secondary process.
    pub stderr: String,
}

/// Outcome of [`single_instance`].
#[derive(Debug)]
pub enum Instance {
    /// This process owns the application bus name and serves `tech.moins.Ouro.App1`.
    Primary(PrimaryGuard),
    /// Another instance already owned the name and handled the forwarded command line.
    Forwarded {
        /// Exit code returned by the primary instance.
        exit: i32,
        /// Standard output returned by the primary instance.
        stdout: String,
        /// Standard error returned by the primary instance.
        stderr: String,
    },
}

#[derive(Debug)]
struct PrimaryGuardInner {
    bus_name: String,
    _name_guard: NameGuard,
    _served: Served,
    quit_requested: Arc<AtomicBool>,
}

/// RAII guard held by the primary instance returned from [`single_instance`].
///
/// Dropping `PrimaryGuard` releases the well-known name and unexports `tech.moins.Ouro.App1`.
#[derive(Debug)]
pub struct PrimaryGuard {
    inner: Box<PrimaryGuardInner>,
}

impl PrimaryGuard {
    /// Well-known D-Bus name owned by this primary instance.
    #[must_use]
    pub fn bus_name(&self) -> &str {
        &self.inner.bus_name
    }

    /// Return `true` once a peer has invoked `tech.moins.Ouro.App1.Quit`.
    #[must_use]
    pub fn quit_requested(&self) -> bool {
        self.inner.quit_requested.load(Ordering::Acquire)
    }
}

/// Validate and decode wire `App1.CommandLine` arguments against `max_arg_bytes`.
///
/// Unknown keys in `options` are ignored (with a debug log); non-allow-listed keys in
/// `options["env"]` are silently dropped. Any single argument, `cwd`, or option string exceeding
/// `max_arg_bytes` is rejected.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::decode_command_line;
///
/// let cmd = decode_command_line(vec![b"app".to_vec()], b"/tmp".to_vec(), HashMap::new(), 1024)
///     .expect("decode");
/// assert_eq!(cmd.argv.len(), 1);
/// assert!(decode_command_line(vec![vec![b'a'; 2048]], b"/tmp".to_vec(), HashMap::new(), 1024).is_err());
/// ```
pub fn decode_command_line(
    argv: Vec<Vec<u8>>,
    cwd: Vec<u8>,
    options: HashMap<String, OwnedVariant>,
    max_arg_bytes: u32,
) -> Result<CommandLine, IpcError> {
    let cap = usize::try_from(max_arg_bytes).unwrap_or(65_536);
    if cwd.len() > cap {
        return Err(IpcError::InvalidTarget {
            what: "app",
            field: "cwd",
            trace: Trace::capture(),
        });
    }
    if argv.len() > cap {
        return Err(IpcError::InvalidTarget {
            what: "app",
            field: "argv",
            trace: Trace::capture(),
        });
    }
    let mut decoded_argv = Vec::with_capacity(argv.len());
    let mut total_argv_bytes: usize = 0;
    for arg in argv {
        total_argv_bytes = total_argv_bytes.saturating_add(arg.len());
        if arg.len() > cap || total_argv_bytes > cap {
            return Err(IpcError::InvalidTarget {
                what: "app",
                field: "argv",
                trace: Trace::capture(),
            });
        }
        decoded_argv.push(OsString::from_vec(arg));
    }

    if options.len() > cap {
        return Err(IpcError::InvalidTarget {
            what: "app",
            field: "options",
            trace: Trace::capture(),
        });
    }

    let mut activation_token = None;
    let mut env = BTreeMap::new();
    let mut unknown_keys = Vec::new();

    for (key, val) in options {
        if key.len() > cap {
            return Err(IpcError::InvalidTarget {
                what: "app",
                field: "options",
                trace: Trace::capture(),
            });
        }
        match key.as_str() {
            "activation_token" => {
                if let Ok(token) = String::try_from(val) {
                    if token.len() > cap {
                        return Err(IpcError::InvalidTarget {
                            what: "app",
                            field: "activation_token",
                            trace: Trace::capture(),
                        });
                    }
                    activation_token = Some(token);
                } else {
                    return Err(IpcError::InvalidTarget {
                        what: "app",
                        field: "activation_token",
                        trace: Trace::capture(),
                    });
                }
            }
            "env" => {
                if let Ok(map) = HashMap::<String, String>::try_from(val) {
                    for (ek, ev) in map {
                        if ek.len() > cap {
                            return Err(IpcError::InvalidTarget {
                                what: "app",
                                field: "env",
                                trace: Trace::capture(),
                            });
                        }
                        if ALLOWED_ENV_KEYS.contains(&ek.as_str()) {
                            if ev.len() > cap {
                                return Err(IpcError::InvalidTarget {
                                    what: "app",
                                    field: "env",
                                    trace: Trace::capture(),
                                });
                            }
                            env.insert(ek, ev);
                        }
                    }
                } else {
                    return Err(IpcError::InvalidTarget {
                        what: "app",
                        field: "env",
                        trace: Trace::capture(),
                    });
                }
            }
            _ => {
                unknown_keys.push(key);
            }
        }
    }

    if !unknown_keys.is_empty() {
        tracing::debug!(
            target: "ouro_ipc",
            iface = APP1_IFACE,
            member = "CommandLine",
            keys = ?unknown_keys,
            "ignoring unknown a{{sv}} keys in App1.CommandLine"
        );
    }

    Ok(CommandLine {
        argv: decoded_argv,
        cwd: PathBuf::from(OsString::from_vec(cwd)),
        activation_token,
        env,
    })
}

type CommandHandler = Arc<dyn Fn(CommandLine) -> CommandReply + Send + Sync + 'static>;

/// D-Bus service implementation of `tech.moins.Ouro.App1`.
pub struct App1 {
    exec: ouro_runtime::Exec,
    handler: CommandHandler,
    quit_requested: Arc<AtomicBool>,
    version: String,
    max_arg_bytes: u32,
}

#[interface(name = "tech.moins.Ouro.App1")]
impl App1 {
    async fn command_line(
        &self,
        #[zbus(header)] hdr: zbus::message::Header<'_>,
        argv: Vec<Vec<u8>>,
        cwd: Vec<u8>,
        options: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<(i32, String, String)> {
        let span = ouro_runtime::perf_span!("ipc.serve.method", member = "CommandLine");
        let argc = argv.len();
        let cmd = match decode_command_line(argv, cwd, options, self.max_arg_bytes) {
            Ok(c) => c,
            Err(err) => {
                let sender = hdr.sender().map(|s| s.as_str()).unwrap_or("");
                tracing::warn!(
                    target: "ouro_ipc",
                    iface = APP1_IFACE,
                    member = "CommandLine",
                    sender,
                    argc,
                    error = %err,
                    "rejected invalid or oversized App1.CommandLine arguments"
                );
                return Err(zbus::fdo::Error::InvalidArgs(err.to_string()));
            }
        };

        let handler = Arc::clone(&self.handler);
        let job = self.exec.blocking("ipc.app.command_line", move || {
            let _origin_guard = enter_origin(Origin::Forwarded);
            handler(cmd)
        });
        let reply = std::future::IntoFuture::into_future(job)
            .instrument(span)
            .await
            .map_err(|err| {
                tracing::error!(
                    target: "ouro_ipc",
                    iface = APP1_IFACE,
                    member = "CommandLine",
                    error = %err,
                    "App1.CommandLine blocking job failed"
                );
                zbus::fdo::Error::Failed("background job failed".to_owned())
            })?;
        Ok((reply.exit, reply.stdout, reply.stderr))
    }

    fn quit(&self) {
        self.quit_requested.store(true, Ordering::Release);
    }

    #[zbus(property)]
    fn version(&self) -> &str {
        &self.version
    }
}

fn resolve_app_bus_name(app: &str) -> Result<String, IpcError> {
    let candidate = if app.contains('.') {
        app.to_owned()
    } else {
        format!("tech.moins.Ouro.{app}")
    };
    if WellKnownName::try_from(candidate.as_str()).is_err() {
        return Err(IpcError::InvalidTarget {
            what: "app",
            field: "dest",
            trace: Trace::capture(),
        });
    }
    Ok(candidate)
}

fn collect_forwarded_options() -> HashMap<String, OwnedVariant> {
    let mut env_map = HashMap::new();
    for &key in ALLOWED_ENV_KEYS {
        if let Ok(val) = std::env::var(key) {
            env_map.insert(key.to_owned(), val);
        }
    }
    let mut opts = HashMap::new();
    if let Some(tok) = env_map.get("XDG_ACTIVATION_TOKEN")
        && let Ok(v) = zbus::Variant::from(tok.as_str()).try_into_owned()
    {
        opts.insert("activation_token".to_owned(), v);
    }
    if !env_map.is_empty()
        && let Ok(v) = zbus::Variant::from(env_map).try_into_owned()
    {
        opts.insert("env".to_owned(), v);
    }
    opts
}

/// Acquire single-instance ownership for `app` on `bus`, or forward `argv` to the running primary.
///
/// `handler` runs on an `Exec::blocking` job under the R19 [`Origin::Forwarded`] drop guard.
/// Exports `tech.moins.Ouro.App1` at `/tech/moins/Ouro/App` **before** requesting the well-known
/// bus name so simultaneous launches never observe a race between name ownership and object
/// availability.
///
/// ```no_run
/// use std::ffi::OsString;
/// use ouro_ipc::{Bus, CommandReply, Instance, single_instance};
///
/// # fn demo(bus: &Bus) -> Result<(), ouro_ipc::IpcError> {
/// let inst = single_instance(bus, "ControlCenter", &[OsString::from("app")], |_cmd| {
///     CommandReply { exit: 0, stdout: String::new(), stderr: String::new() }
/// })?;
/// match inst {
///     Instance::Primary(_guard) => {}
///     Instance::Forwarded { exit, .. } => { let _ = exit; }
/// }
/// # Ok(())
/// # }
/// ```
pub fn single_instance(
    bus: &Bus,
    app: &str,
    argv: &[OsString],
    handler: impl Fn(CommandLine) -> CommandReply + Send + Sync + 'static,
) -> Result<Instance, IpcError> {
    let bus_name = resolve_app_bus_name(app)?;
    let quit_requested = Arc::new(AtomicBool::new(false));
    let app_iface = App1 {
        exec: bus.exec().clone(),
        handler: Arc::new(handler),
        quit_requested: Arc::clone(&quit_requested),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        max_arg_bytes: *bus.config().max_arg_bytes(),
    };

    // Export App1 BEFORE RequestName so the winner can immediately serve CommandLine.
    let served = bus.serve(APP1_PATH, app_iface, Version::new(1, 0, &[]))?;

    match bus.own_name(&bus_name, NameMode::Unique) {
        Ok(name_guard) => {
            tracing::info!(
                target: "ouro_ipc",
                name = %bus_name,
                state = "primary",
                "single_instance acquired primary ownership"
            );
            Ok(Instance::Primary(PrimaryGuard {
                inner: Box::new(PrimaryGuardInner {
                    bus_name,
                    _name_guard: name_guard,
                    _served: served,
                    quit_requested,
                }),
            }))
        }
        Err(IpcError::NameExists { .. }) => {
            drop(served);
            let raw_argv: Vec<Vec<u8>> = argv.iter().map(|a| a.as_bytes().to_vec()).collect();
            let raw_cwd: Vec<u8> = std::env::current_dir()
                .map(|p| p.into_os_string().into_vec())
                .unwrap_or_default();
            let options = collect_forwarded_options();
            let target = Target {
                dest: &bus_name,
                path: APP1_PATH,
                iface: APP1_IFACE,
                what: "app",
            };
            let (exit, stdout, stderr): (i32, String, String) = bus.call(
                &target,
                "CommandLine",
                &(raw_argv, raw_cwd, options),
                CallOpts::DEFAULT,
            )?;
            tracing::info!(
                target: "ouro_ipc",
                name = %bus_name,
                state = "forwarded",
                "single_instance forwarded command line to primary"
            );
            Ok(Instance::Forwarded {
                exit,
                stdout,
                stderr,
            })
        }
        Err(err) => Err(err),
    }
}
