//! Integration tests for `ModuleHost1` R19 origin enforcement (`Origin::Module`, R3-m1/R75-1,
//! F30) and bounded per-module `Exec::serial` F22 flood protection (CORE-007 acceptance 17).

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use ouro_ipc::module::{
    HelloReply, HelloRequest, InvokeReply, Module1, ModuleClient, ModuleHandler, ModuleHost1,
    ModuleHostHandler, P2pModuleEndpoint, ViewNode,
};
use ouro_ipc::{
    Activation, Bus, BusKind, CallOpts, IpcConfig, IpcError, NameMode, Origin, Target, Version,
    current_origin, r19,
};
use ouro_test::dbus::{TestBus, p2p_pair};
use zbus::{OwnedVariant, Variant, interface};

struct MockPrivilegedHelper {
    apply_hits: Arc<AtomicU32>,
    cancel_hits: Arc<AtomicU32>,
    query_hits: Arc<AtomicU32>,
    interactive_hits: Arc<AtomicU32>,
}

#[interface(name = "tech.moins.Ouro.Privileged1")]
impl MockPrivilegedHelper {
    fn apply(&self, _plan_id: &str) -> String {
        self.apply_hits.fetch_add(1, Ordering::SeqCst);
        "applied".to_owned()
    }

    fn cancel_job(&self, _job_id: &str) -> bool {
        self.cancel_hits.fetch_add(1, Ordering::SeqCst);
        true
    }

    fn query(&self, key: &str) -> String {
        self.query_hits.fetch_add(1, Ordering::SeqCst);
        format!("val:{key}")
    }

    fn interactive_action(&self) -> String {
        self.interactive_hits.fetch_add(1, Ordering::SeqCst);
        "ok".to_owned()
    }
}

struct NoopModule;

impl ModuleHandler for NoopModule {
    fn hello(&self, _req: HelloRequest) -> zbus::fdo::Result<HelloReply> {
        Ok(HelloReply {
            module_api: (1, 0),
            manifest: HashMap::new(),
        })
    }

    fn view(&self, since: u64) -> zbus::fdo::Result<(u64, Vec<ViewNode>)> {
        Ok((since, Vec::new()))
    }

    fn invoke(
        &self,
        _node: u32,
        _action: String,
        _args: HashMap<String, OwnedVariant>,
    ) -> zbus::fdo::Result<InvokeReply> {
        Ok(InvokeReply {
            status: 0,
            message: String::new(),
        })
    }

    fn configure(&self, _values: HashMap<String, OwnedVariant>) -> zbus::fdo::Result<()> {
        Ok(())
    }

    fn stop(&self) -> zbus::fdo::Result<()> {
        Ok(())
    }
}

struct R19TestHostHandler {
    bus: Bus,
    exec: ouro_runtime::Exec,
    helper_unique: String,
}

impl ModuleHostHandler for R19TestHostHandler {
    fn open_page(&self, page: String) -> zbus::fdo::Result<()> {
        let target = Target {
            dest: r19::PRIVILEGED_DEST,
            path: "/tech/moins/Ouro/Privileged",
            iface: "tech.moins.Ouro.Privileged1",
            what: "privileged",
        };
        assert_eq!(current_origin(), Origin::Module);

        match page.as_str() {
            "unregistered" => {
                let r1 =
                    self.bus
                        .call::<(&str,), String>(&target, "Query", &("k",), CallOpts::DEFAULT);
                let r2 =
                    self.bus
                        .call::<(&str,), String>(&target, "Apply", &("p",), CallOpts::DEFAULT);
                let r3 = self.bus.call::<(&str,), bool>(
                    &target,
                    "CancelJob",
                    &("j",),
                    CallOpts::DEFAULT,
                );
                let r4 = self.bus.call::<(), String>(
                    &target,
                    "InteractiveAction",
                    &(),
                    CallOpts::interactive(),
                );
                let r5 = self.bus.start_service(
                    r19::PRIVILEGED_DEST,
                    Activation::AllowListed,
                    "privileged",
                );
                assert!(matches!(r1, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r2, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r3, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r4, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r5, Err(IpcError::ForwardedPrivileged { .. })));
                Ok(())
            }
            "registered" => {
                let q: String = self
                    .bus
                    .call(&target, "Query", &("mod",), CallOpts::DEFAULT)
                    .expect("registered read-only Query succeeds under Origin::Module");
                assert_eq!(q, "val:mod");
                let r_apply =
                    self.bus
                        .call::<(&str,), String>(&target, "Apply", &("p",), CallOpts::DEFAULT);
                let r_cancel = self.bus.call::<(&str,), bool>(
                    &target,
                    "CancelJob",
                    &("j",),
                    CallOpts::DEFAULT,
                );
                let r_inter = self.bus.call::<(), String>(
                    &target,
                    "InteractiveAction",
                    &(),
                    CallOpts::interactive(),
                );
                let r_start = self.bus.start_service(
                    r19::PRIVILEGED_DEST,
                    Activation::AllowListed,
                    "privileged",
                );
                let r_with = self.bus.with(CallOpts::DEFAULT, |_c| async move { Ok(()) });
                let unique_target = Target {
                    dest: self.helper_unique.as_str(),
                    path: "/tech/moins/Ouro/Privileged",
                    iface: "tech.moins.Ouro.Privileged1",
                    what: "privileged",
                };
                let r_unique = self.bus.call::<(&str,), String>(
                    &unique_target,
                    "Apply",
                    &("u",),
                    CallOpts::DEFAULT,
                );
                assert!(matches!(r_apply, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(
                    r_cancel,
                    Err(IpcError::ForwardedPrivileged { .. })
                ));
                assert!(matches!(r_inter, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r_start, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r_with, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(
                    r_unique,
                    Err(IpcError::ForwardedPrivileged { .. })
                ));
                Ok(())
            }
            "block_on_local" => {
                let b = self.bus.clone();
                let (r_apply, r_inter) = self.exec.block_on_local(async move {
                    assert!(ouro_runtime::on_async_worker());
                    assert_eq!(current_origin(), Origin::Module);
                    let ra =
                        b.call::<(&str,), String>(&target, "Apply", &("p",), CallOpts::DEFAULT);
                    let ri = b.call::<(), String>(
                        &target,
                        "InteractiveAction",
                        &(),
                        CallOpts::interactive(),
                    );
                    (ra, ri)
                });
                assert!(matches!(r_apply, Err(IpcError::ForwardedPrivileged { .. })));
                assert!(matches!(r_inter, Err(IpcError::ForwardedPrivileged { .. })));
                Ok(())
            }
            "concurrent_async_spawn" => {
                let b = self.bus.clone();
                let job = self.exec.async_spawn("module.r19.concurrent", async move {
                    let orig = current_origin();
                    let res =
                        b.call::<(&str,), String>(&target, "Query", &("x",), CallOpts::DEFAULT);
                    (orig, res)
                });
                let (orig, res) = self
                    .exec
                    .block_on_local(async move { job.await })
                    .expect("join concurrent async_spawn");
                assert_eq!(
                    orig,
                    Origin::Local,
                    "Origin::Module must never leak to async_spawn"
                );
                assert!(matches!(res, Err(IpcError::Reentrant { .. })));
                Ok(())
            }
            "panic" => {
                panic!("intentional ModuleHost1 handler panic");
            }
            "ok" => Ok(()),
            other => Err(zbus::fdo::Error::InvalidArgs(format!(
                "unexpected page {other}"
            ))),
        }
    }

    fn request_attention(&self) -> zbus::fdo::Result<()> {
        assert_eq!(current_origin(), Origin::Module);
        Ok(())
    }

    fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> {
        assert_eq!(current_origin(), Origin::Module);
        let mut map = HashMap::new();
        map.insert(
            "host".to_owned(),
            Variant::from("ouro-test")
                .try_into_owned()
                .expect("variant"),
        );
        Ok(map)
    }
}

#[test]
fn module_host1_enforces_r19_block_on_local_no_leak_and_panic_reset() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let helper_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("helper bus");
    let _helper_name = helper_bus
        .own_name(r19::PRIVILEGED_DEST, NameMode::Unique)
        .expect("own privileged dest");
    let helper_unique = helper_bus.unique_name().expect("helper unique name");

    let apply_hits = Arc::new(AtomicU32::new(0));
    let cancel_hits = Arc::new(AtomicU32::new(0));
    let query_hits = Arc::new(AtomicU32::new(0));
    let interactive_hits = Arc::new(AtomicU32::new(0));

    let _helper_served = helper_bus
        .serve(
            "/tech/moins/Ouro/Privileged",
            MockPrivilegedHelper {
                apply_hits: Arc::clone(&apply_hits),
                cancel_hits: Arc::clone(&cancel_hits),
                query_hits: Arc::clone(&query_hits),
                interactive_hits: Arc::clone(&interactive_hits),
            },
            Version::new(1, 0, &[]),
        )
        .expect("serve mock helper");

    let host_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("host bus");
    let host_iface = ModuleHost1::new(
        ex,
        "r19-mod",
        NonZeroUsize::new(4).expect("non-zero"),
        *cfg.max_arg_bytes(),
        R19TestHostHandler {
            bus: host_bus,
            exec: ex.clone(),
            helper_unique,
        },
    );

    let (server_conn, client_conn) = p2p_pair(ex).expect("p2p pair");
    let _host_client =
        ModuleClient::from_p2p_connection(ex, "r19-mod", server_conn, &cfg, Some(host_iface))
            .expect("host p2p");
    let mod_ep = P2pModuleEndpoint::from_connection(
        ex,
        client_conn,
        Module1::new(ex, *cfg.max_arg_bytes(), NoopModule),
        &cfg,
    )
    .expect("module p2p");

    // 1. Unregistered fails closed.
    mod_ep
        .open_page("unregistered", CallOpts::DEFAULT)
        .expect("unregistered assertions");
    assert_eq!(apply_hits.load(Ordering::SeqCst), 0);
    assert_eq!(cancel_hits.load(Ordering::SeqCst), 0);
    assert_eq!(query_hits.load(Ordering::SeqCst), 0);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // 2. Register read-only Query; Apply/CancelJob/interactive/start_service/with/unique still denied.
    r19::register(r19::PRIVILEGED_DEST, &["Query"]).expect("register Query");
    mod_ep
        .open_page("registered", CallOpts::DEFAULT)
        .expect("registered assertions");
    assert_eq!(query_hits.load(Ordering::SeqCst), 1);
    assert_eq!(apply_hits.load(Ordering::SeqCst), 0);
    assert_eq!(cancel_hits.load(Ordering::SeqCst), 0);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // 3. block_on_local inside ModuleHost1 handler gets ForwardedPrivileged (R19 before R10).
    mod_ep
        .open_page("block_on_local", CallOpts::DEFAULT)
        .expect("block_on_local assertions");
    assert_eq!(apply_hits.load(Ordering::SeqCst), 0);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // 4. Concurrent async_spawn sees Origin::Local (no leak).
    mod_ep
        .open_page("concurrent_async_spawn", CallOpts::DEFAULT)
        .expect("concurrent_async_spawn assertions");

    // 5. Panic inside handler fails that call and resets pool thread origin to Local.
    let panic_res = mod_ep.open_page("panic", CallOpts::DEFAULT);
    assert!(
        panic_res.is_err(),
        "panicking handler must return D-Bus error"
    );

    for _ in 0..8 {
        let job = ex.blocking("module.r19.post_panic", current_origin);
        let orig = ex
            .run(async move { job.await }, Duration::from_secs(2))
            .expect("run")
            .expect("job");
        assert_eq!(
            orig,
            Origin::Local,
            "Origin::Module leaked after handler panic"
        );
    }

    // 6. Queue remains usable after a single panic.
    mod_ep
        .open_page("ok", CallOpts::DEFAULT)
        .expect("host handler recovers after panic");
}

struct Gate {
    state: Mutex<(bool, u32)>,
    cv: Condvar,
}

impl Gate {
    fn new() -> Self {
        Self {
            state: Mutex::new((false, 0)),
            cv: Condvar::new(),
        }
    }

    fn enter_and_wait(&self) {
        let mut g = self.state.lock().expect("lock");
        g.1 += 1;
        self.cv.notify_all();
        while !g.0 {
            g = self.cv.wait(g).expect("wait");
        }
    }

    fn wait_entered(&self, min: u32) {
        let mut g = self.state.lock().expect("lock");
        while g.1 < min {
            g = self.cv.wait(g).expect("wait");
        }
    }

    fn release(&self) {
        let mut g = self.state.lock().expect("lock");
        g.0 = true;
        self.cv.notify_all();
    }
}

struct BlockingHostHandler {
    gate: Arc<Gate>,
}

impl ModuleHostHandler for BlockingHostHandler {
    fn open_page(&self, _page: String) -> zbus::fdo::Result<()> {
        self.gate.enter_and_wait();
        Ok(())
    }

    fn request_attention(&self) -> zbus::fdo::Result<()> {
        self.gate.enter_and_wait();
        Ok(())
    }

    fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> {
        Ok(HashMap::new())
    }
}

#[test]
fn module_host1_f22_flood_replies_limits_exceeded_without_exhausting_blocking_pool() {
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let gate = Arc::new(Gate::new());

    // Cap in-flight calls for this module at 2 (1 running + 1 queued).
    let host_iface = ModuleHost1::new(
        ex,
        "flood-mod",
        NonZeroUsize::new(2).expect("non-zero"),
        *cfg.max_arg_bytes(),
        BlockingHostHandler {
            gate: Arc::clone(&gate),
        },
    );

    let (server_conn, client_conn) = p2p_pair(ex).expect("p2p pair");
    let _host_client =
        ModuleClient::from_p2p_connection(ex, "flood-mod", server_conn, &cfg, Some(host_iface))
            .expect("host p2p");
    let mod_ep = Arc::new(
        P2pModuleEndpoint::from_connection(
            ex,
            client_conn,
            Module1::new(ex, *cfg.max_arg_bytes(), NoopModule),
            &cfg,
        )
        .expect("module p2p"),
    );

    // Spawn 2 in-flight calls that fill the cap (1 running on serial worker, 1 queued).
    let ep1 = Arc::clone(&mod_ep);
    let t1 = std::thread::spawn(move || ep1.open_page("p1", CallOpts::DEFAULT));
    gate.wait_entered(1);

    let ep2 = Arc::clone(&mod_ep);
    let t2 = std::thread::spawn(move || ep2.open_page("p2", CallOpts::DEFAULT));
    // Brief pause so call #2 reaches the server and occupies the 2nd in-flight slot.
    std::thread::sleep(Duration::from_millis(30));

    // Flood 12 extra calls: every excess call must fail IMMEDIATELY with IpcError::Limits.
    let flood_start = Instant::now();
    let mut limits_count = 0usize;
    for i in 0..12 {
        let res = mod_ep.open_page(&format!("flood-{i}"), CallOpts::DEFAULT);
        assert!(
            matches!(res, Err(IpcError::Limits { .. })),
            "overflow call {i} must reply LimitsExceeded immediately, got {res:?}"
        );
        limits_count += 1;
    }
    assert_eq!(limits_count, 12);
    assert!(
        flood_start.elapsed() < Duration::from_secs(1),
        "LimitsExceeded replies must be immediate, took {:?}",
        flood_start.elapsed()
    );

    // While the flooding module is blocked, an unrelated Exec::blocking job still completes immediately.
    let probe_start = Instant::now();
    let probe = ex.blocking("f22.unrelated_probe", || 42u32);
    let val = ex
        .run(async move { probe.await }, Duration::from_millis(500))
        .expect("unrelated blocking job must not be starved")
        .expect("probe ok");
    assert_eq!(val, 42);
    assert!(probe_start.elapsed() < Duration::from_millis(250));

    // Release the gate and confirm the 2 admitted calls complete cleanly.
    gate.release();
    t1.join().expect("t1 join").expect("call 1 ok");
    t2.join().expect("t2 join").expect("call 2 ok");
}
