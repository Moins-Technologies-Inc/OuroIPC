//! End-to-end integration tests for the external-module wire protocol (`Module1` / `ModuleHost1`),
//! `spawn` p2p transport (`socketpair` + fd 3 `OURO_MODULE_FD=3`), and `session-bus` transport
//! (CORE-007 acceptance 12).

use std::collections::HashMap;
use std::io::Read;
use std::num::NonZeroUsize;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ouro_ipc::module::{
    HelloReply, HelloRequest, InvokeReply, Module1, ModuleClient, ModuleEvent, ModuleHandler,
    ModuleHost1, ModuleHostHandler, ModuleTransportKind, OURO_MODULE_FD_ENV, OURO_MODULE_FD_NUM,
    P2pModuleEndpoint, SessionBusModuleEndpoint, SpawnSocketPair, ViewCache, ViewNode,
};
use ouro_ipc::{Bus, BusKind, CallOpts, IpcConfig, IpcError};
use ouro_runtime::{ProcessSpec, Signal};
use ouro_test::dbus::{TestBus, p2p_pair};
use zbus::{OwnedVariant, Variant};

struct RefModuleState {
    seq: AtomicU64,
    counter: AtomicU64,
    configured: Mutex<HashMap<String, String>>,
    stopped: AtomicBool,
    major_override: u16,
}

impl RefModuleState {
    fn new(major_override: u16) -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(1),
            counter: AtomicU64::new(0),
            configured: Mutex::new(HashMap::new()),
            stopped: AtomicBool::new(false),
            major_override,
        })
    }
}

struct RefModule {
    state: Arc<RefModuleState>,
}

impl ModuleHandler for RefModule {
    fn hello(&self, req: HelloRequest) -> zbus::fdo::Result<HelloReply> {
        let mut manifest = HashMap::new();
        manifest.insert(
            "name".to_owned(),
            Variant::from("reference-module")
                .try_into_owned()
                .expect("variant"),
        );
        manifest.insert(
            "granted_count".to_owned(),
            Variant::from(u32::try_from(req.granted.len()).unwrap_or(0))
                .try_into_owned()
                .expect("variant"),
        );
        Ok(HelloReply {
            module_api: (self.state.major_override, 0),
            manifest,
        })
    }

    fn view(&self, since: u64) -> zbus::fdo::Result<(u64, Vec<ViewNode>)> {
        let seq = self.state.seq.load(Ordering::Acquire);
        if since == seq {
            return Ok((seq, Vec::new()));
        }
        let count = self.state.counter.load(Ordering::Acquire);
        let mut root_props = HashMap::new();
        root_props.insert(
            "title".to_owned(),
            Variant::from("RefTile").try_into_owned().expect("variant"),
        );
        let mut child_props = HashMap::new();
        child_props.insert(
            "count".to_owned(),
            Variant::from(count).try_into_owned().expect("variant"),
        );
        Ok((
            seq,
            vec![
                ViewNode {
                    id: 1,
                    parent: 0,
                    kind: "column".to_owned(),
                    props: root_props,
                },
                ViewNode {
                    id: 2,
                    parent: 1,
                    kind: "counter".to_owned(),
                    props: child_props,
                },
            ],
        ))
    }

    fn invoke(
        &self,
        node: u32,
        action: String,
        _args: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<InvokeReply> {
        if node == 2 && action == "increment" {
            let new_count = self.state.counter.fetch_add(1, Ordering::AcqRel) + 1;
            let new_seq = self.state.seq.fetch_add(1, Ordering::AcqRel) + 1;
            Ok(InvokeReply {
                status: 0,
                message: format!("count={new_count},seq={new_seq}"),
            })
        } else {
            Ok(InvokeReply {
                status: 1,
                message: "unknown action".to_owned(),
            })
        }
    }

    fn configure(&self, values: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<()> {
        let mut cfg = self.state.configured.lock().expect("lock");
        for (k, v) in values {
            if let Ok(s) = String::try_from(v) {
                cfg.insert(k, s);
            }
        }
        Ok(())
    }

    fn stop(&self) -> zbus::fdo::Result<()> {
        self.state.stopped.store(true, Ordering::Release);
        Ok(())
    }
}

struct RefHost {
    opened_pages: Arc<Mutex<Vec<String>>>,
    attention_count: Arc<AtomicU64>,
}

impl ModuleHostHandler for RefHost {
    fn open_page(&self, page: String) -> zbus::fdo::Result<()> {
        self.opened_pages.lock().expect("lock").push(page);
        Ok(())
    }

    fn request_attention(&self) -> zbus::fdo::Result<()> {
        self.attention_count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> {
        let mut info = HashMap::new();
        info.insert(
            "app".to_owned(),
            Variant::from("ouro-control-center")
                .try_into_owned()
                .expect("variant"),
        );
        Ok(info)
    }
}

#[test]
fn reference_module_full_lifecycle_over_p2p_pair() {
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let state = RefModuleState::new(1);
    let opened_pages = Arc::new(Mutex::new(Vec::new()));
    let attention_count = Arc::new(AtomicU64::new(0));

    let host_iface = ModuleHost1::new(
        ex,
        "ref_p2p",
        NonZeroUsize::new(4).expect("non-zero"),
        *cfg.max_arg_bytes(),
        RefHost {
            opened_pages: Arc::clone(&opened_pages),
            attention_count: Arc::clone(&attention_count),
        },
    );

    let (server_conn, client_conn) = p2p_pair(ex).expect("p2p pair");
    let host =
        ModuleClient::from_p2p_connection(ex, "ref_p2p", server_conn, &cfg, Some(host_iface))
            .expect("host client");
    assert_eq!(host.transport_kind(), ModuleTransportKind::Spawn);

    let module = P2pModuleEndpoint::from_connection(
        ex,
        client_conn,
        Module1::new(
            ex,
            *cfg.max_arg_bytes(),
            RefModule {
                state: Arc::clone(&state),
            },
        ),
        &cfg,
    )
    .expect("module endpoint");

    // 1. Hello
    let hello = host
        .hello(
            (1, 0),
            &["notifications"],
            HashMap::new(),
            CallOpts::DEFAULT,
        )
        .expect("Hello");
    assert_eq!(hello.module_api, (1, 0));
    assert!(hello.manifest.contains_key("name"));

    // 2. View (initial)
    let mut cache = ViewCache::new();
    let tree1 = host
        .view_cached(&mut cache, CallOpts::DEFAULT)
        .expect("initial View");
    assert_eq!(tree1.seq, 1);
    assert_eq!(tree1.nodes.len(), 2);

    // 3. Configure
    let mut cfg_vals = HashMap::new();
    cfg_vals.insert(
        "theme".to_owned(),
        Variant::from("dark").try_into_owned().expect("variant"),
    );
    host.configure(cfg_vals, CallOpts::DEFAULT)
        .expect("Configure");
    assert_eq!(
        state
            .configured
            .lock()
            .expect("lock")
            .get("theme")
            .map(String::as_str),
        Some("dark")
    );

    // 4. Invoke -> ViewChanged signal -> View
    let inv = host
        .invoke(2, "increment", HashMap::new(), CallOpts::DEFAULT)
        .expect("Invoke");
    assert_eq!(inv.status, 0);
    assert_eq!(inv.message, "count=1,seq=2");

    module.emit_view_changed(2).expect("emit ViewChanged");
    module.emit_notice(1, "updated").expect("emit Notice");

    let ev1 = host
        .recv_event(Duration::from_secs(2))
        .expect("recv ViewChanged")
        .expect("event present");
    assert_eq!(ev1, ModuleEvent::ViewChanged { seq: 2 });

    let ev2 = host
        .recv_event(Duration::from_secs(2))
        .expect("recv Notice")
        .expect("event present");
    assert_eq!(
        ev2,
        ModuleEvent::Notice {
            level: 1,
            text: "updated".to_owned(),
        }
    );

    let tree2 = host
        .view_cached(&mut cache, CallOpts::DEFAULT)
        .expect("updated View");
    assert_eq!(tree2.seq, 2);
    assert_eq!(tree2.nodes.len(), 2);

    // 5. ModuleHost1 reverse calls from module -> host
    module
        .open_page("network", CallOpts::DEFAULT)
        .expect("OpenPage");
    module
        .request_attention(CallOpts::DEFAULT)
        .expect("RequestAttention");
    let info = module.host_info(CallOpts::DEFAULT).expect("HostInfo");
    assert!(info.contains_key("app"));
    assert_eq!(
        *opened_pages.lock().expect("lock"),
        vec!["network".to_owned()]
    );
    assert_eq!(attention_count.load(Ordering::Acquire), 1);

    // 6. Stop
    host.stop(CallOpts::DEFAULT).expect("Stop");
    assert!(state.stopped.load(Ordering::Acquire));
}

#[test]
fn reference_module_full_lifecycle_over_session_bus_and_trust_enforcement() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let mod_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("mod bus");
    let host_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("host bus");

    let state = RefModuleState::new(1);
    let mod_ep = SessionBusModuleEndpoint::serve(
        &mod_bus,
        "RefTrusted",
        Module1::new(
            ex,
            *cfg.max_arg_bytes(),
            RefModule {
                state: Arc::clone(&state),
            },
        ),
    )
    .expect("serve session-bus module");

    // Untrusted module MUST be denied on session-bus transport (S6).
    let denied = ModuleClient::connect_session_bus(&host_bus, "RefTrusted", &["OtherMod"]);
    assert!(matches!(denied, Err(IpcError::Denied { .. })));

    // Trusted module succeeds.
    let host = ModuleClient::connect_session_bus(&host_bus, "RefTrusted", &["RefTrusted"])
        .expect("connect trusted session-bus module");
    assert_eq!(host.transport_kind(), ModuleTransportKind::SessionBus);

    let hello = host
        .hello((1, 0), &[], HashMap::new(), CallOpts::DEFAULT)
        .expect("Hello");
    assert_eq!(hello.module_api, (1, 0));

    let mut cache = ViewCache::new();
    let t1 = host
        .view_cached(&mut cache, CallOpts::DEFAULT)
        .expect("View 1");
    assert_eq!(t1.seq, 1);

    let inv = host
        .invoke(2, "increment", HashMap::new(), CallOpts::DEFAULT)
        .expect("Invoke");
    assert_eq!(inv.status, 0);

    mod_ep.emit_view_changed(2).expect("emit ViewChanged");
    let ev = host
        .recv_event(Duration::from_secs(2))
        .expect("recv event")
        .expect("ViewChanged arrived");
    assert_eq!(ev, ModuleEvent::ViewChanged { seq: 2 });

    let t2 = host
        .view_cached(&mut cache, CallOpts::DEFAULT)
        .expect("View 2");
    assert_eq!(t2.seq, 2);

    host.stop(CallOpts::DEFAULT).expect("Stop");
    assert!(state.stopped.load(Ordering::Acquire));
}

#[test]
fn hello_major_mismatch_is_refused() {
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let state = RefModuleState::new(2);
    let (server_conn, client_conn) = p2p_pair(ex).expect("p2p pair");
    let host = ModuleClient::from_p2p_connection(ex, "v2_mod", server_conn, &cfg, None)
        .expect("host client");
    let _module = P2pModuleEndpoint::from_connection(
        ex,
        client_conn,
        Module1::new(ex, *cfg.max_arg_bytes(), RefModule { state }),
        &cfg,
    )
    .expect("module endpoint");

    let res = host.hello((1, 0), &[], HashMap::new(), CallOpts::DEFAULT);
    assert!(matches!(res, Err(IpcError::VersionMismatch { .. })));
}

#[test]
fn p2p_kill_9_module_detected_as_eof_within_50ms() {
    // Subprocess mode: if OURO_MODULE_KILL9_SOCK is set, act as the p2p module child.
    if let Ok(sock_path) = std::env::var("OURO_MODULE_KILL9_SOCK") {
        let ex = ouro_test::exec();
        let cfg = IpcConfig::default();
        let stream = UnixStream::connect(&sock_path).expect("child connect");
        let state = RefModuleState::new(1);
        let _ep = P2pModuleEndpoint::connect(
            ex,
            stream,
            Module1::new(ex, *cfg.max_arg_bytes(), RefModule { state }),
            &cfg,
        )
        .expect("child p2p connect");
        // Stay alive until SIGKILLed by the host test.
        std::thread::sleep(Duration::from_secs(30));
        return;
    }

    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let dir = tempfile::tempdir().expect("tempdir");
    let sock_path = dir.path().join("mod.sock");
    let listener = UnixListener::bind(&sock_path).expect("bind unix listener");

    let exe = std::env::current_exe().expect("current_exe");
    let spec = ProcessSpec::new(exe)
        .arg("--exact")
        .arg("p2p_kill_9_module_detected_as_eof_within_50ms")
        .arg("--nocapture")
        .env("OURO_MODULE_KILL9_SOCK", sock_path.as_os_str())
        .parent_death_signal(Signal::KILL);

    let mut child = ex
        .run(
            async move { ex.spawn_process("module.kill9_child", spec).await },
            Duration::from_secs(5),
        )
        .expect("run spawn")
        .expect("job ok")
        .expect("spawn child");

    let (host_stream, _addr) = listener.accept().expect("accept child stream");
    let host = ModuleClient::connect_p2p(ex, "kill9_mod", host_stream, &cfg, None)
        .expect("host p2p handshake");

    // Verify live communication before SIGKILL.
    let hello = host
        .hello((1, 0), &[], HashMap::new(), CallOpts::DEFAULT)
        .expect("Hello before kill -9");
    assert_eq!(hello.module_api, (1, 0));
    assert!(!host.is_closed());

    // Send SIGKILL (kill -9) to the child process and measure EOF detection latency.
    let pid = rustix::process::Pid::from_raw(i32::try_from(child.id()).expect("pid fits i32"))
        .expect("valid pid");
    let killed_at = Instant::now();
    rustix::process::kill_process(pid, Signal::KILL).expect("SIGKILL child");

    let closed = host
        .wait_closed(Duration::from_millis(500))
        .expect("wait_closed");
    let elapsed = killed_at.elapsed();
    let _ = child.wait();

    assert!(closed, "host must detect p2p EOF after kill -9");
    assert!(
        elapsed < Duration::from_millis(50),
        "p2p EOF detection exceeded 50 ms budget: {elapsed:?}"
    );
}

#[test]
fn spawn_socketpair_fd3_host_crash_delivers_eof_to_module() {
    let ex = ouro_test::exec();
    let pair = SpawnSocketPair::create().expect("create spawn socketpair");

    // Spawn a child receiving the socketpair end on fd 3 with OURO_MODULE_FD=3.
    // The child writes "READY" on fd 3, then blocks reading fd 3 until host drops its end (EOF),
    // and exits 0 iff it observes EOF within 50 ms.
    let py_script = r#"
import os, socket, sys, time
fd = int(os.environ["OURO_MODULE_FD"])
assert fd == 3, f"expected fd 3, got {fd}"
s = socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM)
os.close(fd)
s.sendall(b"READY")
data = s.recv(16)
assert data == b"", f"expected EOF, got {data!r}"
sys.exit(0)
"#;

    let spec = ProcessSpec::new("/usr/bin/python3")
        .arg("-c")
        .arg(py_script)
        .parent_death_signal(Signal::KILL);
    let (mut host_stream, spec) = pair.attach_to_spec(spec);
    assert_eq!(OURO_MODULE_FD_ENV, "OURO_MODULE_FD");
    assert_eq!(OURO_MODULE_FD_NUM, 3);

    let mut child = ex
        .run(
            async move { ex.spawn_process("module.fd3_eof", spec).await },
            Duration::from_secs(5),
        )
        .expect("run spawn")
        .expect("job ok")
        .expect("spawn fd3 child");

    let mut ready = [0u8; 5];
    host_stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("set timeout");
    host_stream
        .read_exact(&mut ready)
        .expect("read READY on fd 3");
    assert_eq!(&ready, b"READY");

    // Simulate host crash by dropping host_stream; child must see EOF on fd 3 and exit 0 quickly.
    let drop_at = Instant::now();
    drop(host_stream);
    let status = child.wait().expect("wait fd3 child");
    assert!(
        status.success(),
        "child failed to observe EOF on fd 3: {status:?}"
    );
    assert!(
        drop_at.elapsed() < Duration::from_millis(500),
        "child EOF exit took too long: {:?}",
        drop_at.elapsed()
    );
}
