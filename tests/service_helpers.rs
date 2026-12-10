//! Integration tests for `Bus::serve`, automatic `tech.moins.Ouro.Meta1`, `Version` negotiation,
//! `Served::busy` + `async fn` awaiting `Exec::blocking` (acceptance 14), `caller()` uid/pidfd
//! (acceptance 18 D4 row), and `#[ignore] live_caller_pidfd` (CORE-007 Slice 3).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use ouro_ipc::{
    Bus, BusKind, BusyHandle, CallOpts, CallTimeout, IpcConfig, IpcError, META1_IFACE,
    MetaVersions, NameMode, Target, Version, caller, caller_async,
};
use ouro_test::dbus::TestBus;
use zbus::interface;
use zbus::message::Header;

struct SlowAndQuickService {
    exec: ouro_runtime::Exec,
    busy: Arc<std::sync::OnceLock<BusyHandle>>,
    quick_calls: Arc<AtomicU32>,
    blocking_started: Arc<AtomicBool>,
}

#[interface(name = "tech.moins.Test.Work1")]
impl SlowAndQuickService {
    async fn slow_job(&self) -> zbus::fdo::Result<String> {
        let _guard = self.busy.get().map(BusyHandle::busy);
        let started = Arc::clone(&self.blocking_started);
        let job = self.exec.blocking("test.slow_job", move || {
            started.store(true, Ordering::Release);
            std::thread::sleep(Duration::from_secs(2));
            "done".to_owned()
        });
        job.await
            .map_err(|_| zbus::fdo::Error::Failed("background job failed".into()))
    }

    fn quick(&self, value: u32) -> u32 {
        self.quick_calls.fetch_add(1, Ordering::Relaxed);
        value.wrapping_add(1)
    }
}

struct ExtraIface;

#[interface(name = "tech.moins.Test.Extra2")]
impl ExtraIface {
    fn ping(&self) -> &str {
        "pong"
    }
}

struct CallerInspectService {
    seen_uid: Arc<AtomicU32>,
}

#[interface(name = "tech.moins.Test.CallerInspect1")]
impl CallerInspectService {
    async fn who_am_i(
        &self,
        #[zbus(connection)] conn: &zbus::Connection,
        #[zbus(header)] hdr: Header<'_>,
    ) -> zbus::fdo::Result<u32> {
        let c = caller_async(conn, &hdr)
            .await
            .map_err(|_| zbus::fdo::Error::AccessDenied("caller credentials unavailable".into()))?;
        self.seen_uid.store(c.uid, Ordering::Release);
        Ok(c.uid)
    }
}

#[test]
fn version_negotiation_and_meta1_contents() {
    // Unit-level Version compatibility & highest common major negotiation.
    let v1_0 = Version::new(1, 0, &[]);
    let v1_2 = Version::new(1, 2, &["alpha", "beta"]);
    let v2_0 = Version::new(2, 0, &["gamma"]);

    assert!(v1_2.is_compatible(&v1_0));
    assert!(!v1_0.is_compatible(&v1_2));
    assert!(!v2_0.is_compatible(&v1_0));
    assert!(v1_2.supports_feature("alpha"));
    assert!(!v1_2.supports_feature("gamma"));

    let ours = [v1_0, v2_0];
    assert_eq!(
        Version::negotiate_highest(&ours, &[(1, 3), (2, 1)]),
        Some(&v2_0)
    );
    assert_eq!(Version::negotiate_highest(&ours, &[(1, 3)]), Some(&v1_0));
    assert_eq!(Version::negotiate_highest(&[v2_0], &[(1, 5)]), None);

    // Live Meta1 auto-export via Bus::serve on TestBus.
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let _name = svc_bus
        .own_name("tech.moins.Test.MetaHost", NameMode::Unique)
        .expect("own name");

    let busy_cell = Arc::new(std::sync::OnceLock::new());
    let work_svc = SlowAndQuickService {
        exec: ex.clone(),
        busy: Arc::clone(&busy_cell),
        quick_calls: Arc::new(AtomicU32::new(0)),
        blocking_started: Arc::new(AtomicBool::new(false)),
    };
    let served_work = svc_bus
        .serve(
            "/tech/moins/Test/Meta",
            work_svc,
            Version::new(1, 2, &["fast"]),
        )
        .expect("serve work");
    let served_extra = svc_bus
        .serve(
            "/tech/moins/Test/Meta",
            ExtraIface,
            Version::new(2, 1, &["v2"]),
        )
        .expect("serve extra");

    let meta_target = Target {
        dest: "tech.moins.Test.MetaHost",
        path: "/tech/moins/Test/Meta",
        iface: META1_IFACE,
        what: "meta",
    };
    let versions: MetaVersions = cli_bus
        .get_prop(&meta_target, "Versions")
        .expect("read Meta1.Versions");

    assert_eq!(
        versions.get("tech.moins.Test.Work1"),
        Some(&(1, 2, vec!["fast".to_owned()]))
    );
    assert_eq!(
        versions.get("tech.moins.Test.Extra2"),
        Some(&(2, 1, vec!["v2".to_owned()]))
    );
    assert_eq!(versions.get(META1_IFACE), Some(&(1, 0, Vec::new())));

    // Highest common major negotiation from Meta1 map.
    let picked = Version::negotiate_meta(&versions, "tech.moins.Test.Extra", &[1, 2]);
    assert_eq!(picked, Some(("tech.moins.Test.Extra2".to_owned(), 2, 1)));
    assert_eq!(
        Version::negotiate_meta(&versions, "tech.moins.Test.Extra", &[3]),
        None
    );

    // Dropping one Served removes only that interface from Meta1.Versions.
    drop(served_extra);
    let versions_after: MetaVersions = cli_bus
        .get_prop(&meta_target, "Versions")
        .expect("read Meta1.Versions after drop");
    assert!(versions_after.contains_key("tech.moins.Test.Work1"));
    assert!(!versions_after.contains_key("tech.moins.Test.Extra2"));

    drop(served_work);
}

#[test]
fn async_method_awaiting_2s_blocking_does_not_delay_quick_method_and_holds_busy() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let _name = svc_bus
        .own_name("tech.moins.Test.BusyHost", NameMode::Unique)
        .expect("own name");

    let busy_cell = Arc::new(std::sync::OnceLock::new());
    let quick_calls = Arc::new(AtomicU32::new(0));
    let blocking_started = Arc::new(AtomicBool::new(false));
    let svc = SlowAndQuickService {
        exec: ex.clone(),
        busy: Arc::clone(&busy_cell),
        quick_calls: Arc::clone(&quick_calls),
        blocking_started: Arc::clone(&blocking_started),
    };
    let served = svc_bus
        .serve("/tech/moins/Test/Work", svc, Version::new(1, 0, &[]))
        .expect("serve");
    let _ = busy_cell.set(served.busy_handle());

    assert!(!served.is_busy());

    let cli_slow = cli_bus.clone();
    let slow_thread = std::thread::spawn(move || {
        let target = Target {
            dest: "tech.moins.Test.BusyHost",
            path: "/tech/moins/Test/Work",
            iface: "tech.moins.Test.Work1",
            what: "work",
        };
        cli_slow.call::<(), String>(
            &target,
            "SlowJob",
            &(),
            CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(5_000)),
        )
    });

    // Wait until the 2 s blocking job has started and holds Served::busy().
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while !blocking_started.load(Ordering::Acquire) {
        assert!(
            Instant::now() < wait_deadline,
            "slow blocking job did not start"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        served.is_busy(),
        "Served::is_busy() must be true while blocking job runs"
    );

    // Warm up one call, then measure a quick method on the SAME connection while 2 s job runs.
    let target = Target {
        dest: "tech.moins.Test.BusyHost",
        path: "/tech/moins/Test/Work",
        iface: "tech.moins.Test.Work1",
        what: "work",
    };
    let _ = cli_bus
        .call::<(u32,), u32>(&target, "Quick", &(41,), CallOpts::DEFAULT)
        .expect("warmup quick");

    let start = Instant::now();
    let res: u32 = cli_bus
        .call(&target, "Quick", &(99u32,), CallOpts::DEFAULT)
        .expect("concurrent quick");
    let elapsed = start.elapsed();
    assert_eq!(res, 100);
    assert!(
        elapsed < Duration::from_millis(5),
        "quick method delayed by {elapsed:?} (limit 5 ms) during 2 s Exec::blocking job"
    );

    let slow_reply = slow_thread.join().expect("join slow").expect("slow reply");
    assert_eq!(slow_reply, "done");
    assert!(
        !served.is_busy(),
        "Served::is_busy() must return false after job completes"
    );
}

#[test]
fn caller_resolves_uid_and_fails_closed_when_credentials_unavailable() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let _name = svc_bus
        .own_name("tech.moins.Test.CallerHost", NameMode::Unique)
        .expect("own name");

    let seen_uid = Arc::new(AtomicU32::new(u32::MAX));
    let _served = svc_bus
        .serve(
            "/tech/moins/Test/Caller",
            CallerInspectService {
                seen_uid: Arc::clone(&seen_uid),
            },
            Version::new(1, 0, &[]),
        )
        .expect("serve caller inspect");

    let target = Target {
        dest: "tech.moins.Test.CallerHost",
        path: "/tech/moins/Test/Caller",
        iface: "tech.moins.Test.CallerInspect1",
        what: "caller",
    };
    let my_uid = rustix::process::geteuid().as_raw();
    let reported_uid: u32 = cli_bus
        .call(&target, "WhoAmI", &(), CallOpts::DEFAULT)
        .expect("WhoAmI");
    assert_eq!(reported_uid, my_uid);
    assert_eq!(seen_uid.load(Ordering::Acquire), my_uid);

    // D4 row: peer credentials unavailable (p2p connection has no org.freedesktop.DBus
    // GetConnectionCredentials responder -> caller() errors and fails closed).
    let (conn_a, conn_b) = ouro_test::dbus::p2p_pair(ex).expect("p2p pair");
    let msg = zbus::message::Message::method_call("/test", "Ping")
        .interface("tech.moins.Test.Dummy1")
        .sender(":1.999999")
        .build(&())
        .expect("build msg");
    let hdr = msg.header();
    let err = caller(&conn_a, &hdr).expect_err("caller must fail when credentials unavailable");
    assert!(
        !matches!(err, IpcError::Reentrant { .. }),
        "expected credential/bus error, not Reentrant: {err:?}"
    );
    drop(conn_b);

    // Also verify missing sender fails closed with Denied.
    let msg_no_sender = zbus::message::Message::method_call("/test", "Ping")
        .interface("tech.moins.Test.Dummy1")
        .build(&())
        .expect("build msg");
    let err_no_sender =
        caller(&conn_a, &msg_no_sender.header()).expect_err("missing sender must fail closed");
    assert!(matches!(err_no_sender, IpcError::Denied { .. }));

    // End-to-end D4 row: restricted Debug1 method over p2p (credentials unavailable) -> AccessDenied.
    let (p2p_srv, p2p_cli) = ouro_test::dbus::p2p_pair(ex).expect("p2p pair 2");
    let denied_res = ex
        .run(
            async move {
                p2p_srv
                    .object_server()
                    .at(
                        ouro_ipc::DEBUG1_PATH,
                        ouro_ipc::Debug1::new(ouro_ipc::DebugHooks::in_memory("info"), 65_536),
                    )
                    .await
                    .expect("serve Debug1 on p2p");
                let res = p2p_cli
                    .call_method(
                        None::<&str>,
                        ouro_ipc::DEBUG1_PATH,
                        Some(ouro_ipc::DEBUG1_IFACE),
                        "SetLogFilter",
                        &("debug",),
                    )
                    .await
                    .map(|_| ());
                drop(p2p_srv);
                res
            },
            Duration::from_secs(3),
        )
        .expect("run p2p debug");
    let mapped = ouro_ipc::map_zbus_error(
        &denied_res.expect_err("Debug1 over p2p must deny when credentials unavailable"),
        "debug",
        ouro_ipc::BusLabel::Address,
        Some(ouro_ipc::DEBUG1_IFACE),
    );
    assert!(
        matches!(mapped, IpcError::Denied { .. }),
        "expected Denied, got {mapped:?}"
    );

    let _check_type: HashMap<String, (u16, u16, Vec<String>)> = HashMap::new();
}

#[test]
#[ignore = "requires live dbus-broker on test VM (OuroHub#132)"]
fn live_caller_pidfd() {
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let bus = Bus::connect(ex, BusKind::Session, &cfg).expect("live session bus");
    let unique = bus.unique_name().expect("unique name");
    let msg = zbus::message::Message::method_call("/test", "Ping")
        .sender(unique.as_str())
        .build(&())
        .expect("build");
    let c = bus
        .with(CallOpts::DEFAULT, move |conn| async move {
            caller_async(&conn, &msg.header())
                .await
                .map_err(|_| zbus::Error::Failure("caller_async failed".into()))
        })
        .expect("live caller");
    assert_eq!(c.uid, rustix::process::geteuid().as_raw());
    assert!(c.pidfd.is_some(), "live dbus-broker must provide ProcessFD");
}

struct FakeMeta1;

#[interface(name = "tech.moins.Ouro.Meta1")]
impl FakeMeta1 {
    #[zbus(property)]
    fn versions(&self) -> MetaVersions {
        HashMap::new()
    }
}

struct ForgedDbusDaemon;

#[interface(name = "org.freedesktop.DBus")]
impl ForgedDbusDaemon {
    fn get_connection_credentials(&self, _name: &str) -> HashMap<String, zbus::OwnedVariant> {
        let mut map = HashMap::new();
        map.insert(
            "UnixUserID".to_owned(),
            zbus::Variant::from(0u32)
                .try_into_owned()
                .expect("uid variant"),
        );
        map.insert(
            "ProcessID".to_owned(),
            zbus::Variant::from(1u32)
                .try_into_owned()
                .expect("pid variant"),
        );
        map
    }
}

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn serve_retry_after_unreachable_lazy_bus_still_exports_meta1() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sock = dir.path().join("retry-bus.sock");
    let addr = format!("unix:path={}", sock.display());
    let ex = ouro_test::exec();

    let mut cfg = IpcConfig::default();
    cfg.set_connect_timeout_ms(200);
    cfg.set_reconnect_backoff_ms(vec![]);
    let svc_bus = Bus::lazy(ex, BusKind::Address(addr.clone()), &cfg);

    let first_err = svc_bus
        .serve(
            "/tech/moins/Test/Retry",
            ExtraIface,
            Version::new(1, 0, &[]),
        )
        .expect_err("serve must fail when lazy bus is unreachable");
    assert!(matches!(first_err, IpcError::Unavailable { .. }));

    let child = std::process::Command::new("dbus-daemon")
        .args(["--session", "--nofork", &format!("--address={addr}")])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn dbus-daemon");
    let _daemon = ChildGuard(child);

    let deadline = Instant::now() + Duration::from_secs(3);
    while !sock.exists() {
        assert!(
            Instant::now() < deadline,
            "dbus-daemon socket did not appear"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let _served = svc_bus
        .serve(
            "/tech/moins/Test/Retry",
            ExtraIface,
            Version::new(2, 0, &["retry"]),
        )
        .expect("retry serve must succeed");
    let _name = svc_bus
        .own_name("tech.moins.Test.RetryHost", NameMode::Unique)
        .expect("own name");

    let cli_bus = Bus::connect(ex, BusKind::Address(addr), &cfg).expect("cli bus");
    let meta_target = Target {
        dest: "tech.moins.Test.RetryHost",
        path: "/tech/moins/Test/Retry",
        iface: META1_IFACE,
        what: "meta",
    };
    let versions: MetaVersions = cli_bus
        .get_prop(&meta_target, "Versions")
        .expect("Meta1.Versions must be exported after failed first serve");
    assert_eq!(
        versions.get("tech.moins.Test.Extra2"),
        Some(&(2, 0, vec!["retry".to_owned()]))
    );
    assert_eq!(versions.get(META1_IFACE), Some(&(1, 0, Vec::new())));
}

#[test]
fn serve_duplicate_iface_and_meta1_rejected_without_altering_live_served() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");
    let _name = svc_bus
        .own_name("tech.moins.Test.DupHost", NameMode::Unique)
        .expect("own name");

    // Direct Meta1 export must be rejected.
    let meta_err = svc_bus
        .serve("/tech/moins/Test/Dup", FakeMeta1, Version::new(1, 0, &[]))
        .expect_err("direct Meta1 serve must be rejected");
    assert!(matches!(meta_err, IpcError::InvalidTarget { .. }));

    let served_live = svc_bus
        .serve(
            "/tech/moins/Test/Dup",
            ExtraIface,
            Version::new(2, 1, &["orig"]),
        )
        .expect("initial serve");

    // Duplicate (path, iface) must error and must NOT alter Meta1.Versions or tear down live Served.
    let dup_err = svc_bus
        .serve(
            "/tech/moins/Test/Dup",
            ExtraIface,
            Version::new(2, 9, &["mutated"]),
        )
        .expect_err("duplicate serve must error");
    assert!(matches!(dup_err, IpcError::InvalidTarget { .. }));

    let meta_target = Target {
        dest: "tech.moins.Test.DupHost",
        path: "/tech/moins/Test/Dup",
        iface: META1_IFACE,
        what: "meta",
    };
    let versions: MetaVersions = cli_bus
        .get_prop(&meta_target, "Versions")
        .expect("Meta1.Versions after duplicate error");
    assert_eq!(
        versions.get("tech.moins.Test.Extra2"),
        Some(&(2, 1, vec!["orig".to_owned()]))
    );

    let extra_target = Target {
        dest: "tech.moins.Test.DupHost",
        path: "/tech/moins/Test/Dup",
        iface: "tech.moins.Test.Extra2",
        what: "extra",
    };
    let pong: String = cli_bus
        .call(&extra_target, "Ping", &(), CallOpts::DEFAULT)
        .expect("live ExtraIface must still respond");
    assert_eq!(pong, "pong");

    drop(served_live);
}

#[test]
fn serve_after_reconnect_exports_meta1_and_old_served_drop_keeps_new_intact() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![30, 60]);

    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let served_old = svc_bus
        .serve(
            "/tech/moins/Test/Reconn",
            ExtraIface,
            Version::new(2, 0, &["old"]),
        )
        .expect("old serve");

    let old_unique = svc_bus.unique_name().expect("old unique name");
    tbus.drop_connection(&old_unique).expect("drop connection");
    std::thread::sleep(Duration::from_millis(40));

    let served_new = svc_bus
        .serve(
            "/tech/moins/Test/Reconn",
            ExtraIface,
            Version::new(2, 1, &["new"]),
        )
        .expect("new serve after reconnect");
    let _name_new = svc_bus
        .own_name("tech.moins.Test.ReconnHost", NameMode::Unique)
        .expect("own name on reconnected bus");

    // Dropping the pre-reconnect Served must NOT touch the new connection's Meta1!
    drop(served_old);

    let meta_target = Target {
        dest: "tech.moins.Test.ReconnHost",
        path: "/tech/moins/Test/Reconn",
        iface: META1_IFACE,
        what: "meta",
    };
    let versions: MetaVersions = cli_bus
        .get_prop(&meta_target, "Versions")
        .expect("new connection Meta1.Versions must remain intact after old Served drop");
    assert_eq!(
        versions.get("tech.moins.Test.Extra2"),
        Some(&(2, 1, vec!["new".to_owned()]))
    );
    assert_eq!(versions.get(META1_IFACE), Some(&(1, 0, Vec::new())));

    drop(served_new);
}

#[test]
fn caller_rejects_p2p_peer_forging_get_connection_credentials() {
    let ex = ouro_test::exec();
    let (conn_a, conn_b) = ouro_test::dbus::p2p_pair(ex).expect("p2p pair");

    let conn_b_setup = conn_b.clone();
    ex.run(
        async move {
            conn_b_setup
                .object_server()
                .at("/org/freedesktop/DBus", ForgedDbusDaemon)
                .await
                .expect("serve forged DBus daemon on p2p peer");
        },
        Duration::from_secs(2),
    )
    .expect("setup forged daemon");

    let msg = zbus::message::Message::method_call("/test", "Ping")
        .interface("tech.moins.Test.Dummy1")
        .sender(":1.99")
        .build(&())
        .expect("build msg");
    let hdr = msg.header();

    let sync_err = caller(&conn_a, &hdr).expect_err("p2p forged credentials must be denied (sync)");
    assert!(
        matches!(sync_err, IpcError::Denied { .. }),
        "expected Denied for p2p forged sync caller(), got {sync_err:?}"
    );

    let conn_a_clone = conn_a.clone();
    let async_err = ex
        .run(
            async move { caller_async(&conn_a_clone, &msg.header()).await },
            Duration::from_secs(2),
        )
        .expect("run async caller")
        .expect_err("p2p forged credentials must be denied (async)");
    assert!(
        matches!(async_err, IpcError::Denied { .. }),
        "expected Denied for p2p forged caller_async(), got {async_err:?}"
    );

    drop(conn_b);
}
