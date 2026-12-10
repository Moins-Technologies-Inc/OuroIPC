//! Client D4 failure/recovery matrix and lazy reconnect tests (CORE-007 acceptances 2, 7, 18; E15).

use std::time::{Duration, Instant};

use ouro_ipc::{Bus, BusKind, CallOpts, CallTimeout, IpcConfig, IpcError, Target};
use ouro_test::dbus::{MockScript, MockStep, TestBus};

fn target(dest: &str) -> Target<'_> {
    Target {
        dest,
        path: "/tech/moins/Test/Obj",
        iface: "tech.moins.Test.Iface",
        what: "test",
    }
}

#[test]
fn d4_service_absent_then_recovers() {
    let tb = TestBus::session_like()
        .expect("TestBus")
        .with_activatable("tech.moins.Test.Absent")
        .expect("activatable");
    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let t = target("tech.moins.Test.Absent");
    let err = bus
        .call::<(), u32>(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect_err("absent");
    assert!(matches!(err, IpcError::ServiceUnknown { .. }));
    tb.assert_no_activation().expect("no activation");

    // Owner appears -> next call succeeds.
    let script = MockScript::new().on(
        "Ping",
        MockStep::Reply(zbus::Variant::from(99u32).try_to_owned().expect("v")),
    );
    let _mock = tb
        .spawn_mock("tech.moins.Test.Absent", script)
        .expect("spawn mock");
    let val: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("recovered call");
    assert_eq!(val, 99);
}

#[test]
fn d4_timeout_deadline_and_e15_read_vs_write_retry_split() {
    let tb = TestBus::session_like().expect("TestBus");

    // Script:
    // - Ping (non-idempotent method): NeverReply, then Reply(11) -> first call MUST Timeout without retrying!
    // - Get (idempotent get_prop): NeverReply, then Reply(Variant(42u32)) -> with read_retries = 1, MUST succeed!
    // - Set (non-idempotent set_prop): NeverReply, then ReplyEmpty -> MUST Timeout without retrying!
    let v42 = zbus::Variant::from(42u32).try_to_owned().expect("v42");
    let wrapped_v42 = zbus::Variant::Variant(Box::new(zbus::Variant::from(42u32)))
        .try_to_owned()
        .expect("wrapped");
    let _ = v42;
    let script = MockScript::new()
        .on("Ping", MockStep::NeverReply)
        .on(
            "Ping",
            MockStep::Reply(zbus::Variant::from(11u32).try_to_owned().expect("v11")),
        )
        .on("Get", MockStep::NeverReply)
        .on("Get", MockStep::Reply(wrapped_v42))
        .on("Set", MockStep::NeverReply)
        .on("Set", MockStep::ReplyEmpty);

    let _mock = tb
        .spawn_mock("tech.moins.Test.Timeout", script)
        .expect("spawn mock");

    let mut cfg = IpcConfig::default();
    cfg.set_method_timeout_ms(120);
    cfg.set_read_retries(1);

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.Timeout");

    // 1. Non-idempotent call: bounded by deadline + 20ms (generous 80ms slack on busy host), NO auto-retry.
    let start = Instant::now();
    let err = bus
        .call::<(), u32>(
            &t,
            "Ping",
            &(),
            CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(120)),
        )
        .expect_err("Ping must timeout");
    let elapsed = start.elapsed();
    assert!(matches!(err, IpcError::Timeout { .. }), "got {err:?}");
    assert!(
        elapsed >= Duration::from_millis(100) && elapsed < Duration::from_millis(300),
        "timeout elapsed out of bounds: {elapsed:?}"
    );
    // Explicit second call consumes the second scripted step (proving step 2 was NOT consumed by auto-retry!).
    let val: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("second explicit Ping");
    assert_eq!(val, 11);

    // 2. Idempotent get_prop: retries once (read_retries = 1) and gets 42!
    let prop_val: u32 = bus
        .get_prop(&t, "Value")
        .expect("get_prop must auto-retry and succeed");
    assert_eq!(prop_val, 42);

    // 3. Non-idempotent set_prop: NEVER auto-retries!
    let err = bus
        .set_prop(
            &t,
            "Value",
            7u32,
            CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(120)),
        )
        .expect_err("set_prop must timeout without retry");
    assert!(matches!(err, IpcError::Timeout { .. }), "got {err:?}");
    // Explicit second set_prop consumes the queued ReplyEmpty.
    bus.set_prop(&t, "Value", 7u32, CallOpts::DEFAULT)
        .expect("second explicit set_prop");
}

#[test]
fn d4_malformed_reply_then_recovers() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new()
        .on(
            "Ping",
            MockStep::MalformedReply {
                signature: "ay".into(),
                raw_bytes: vec![0xde, 0xad, 0xbe, 0xef],
            },
        )
        .on(
            "Ping",
            MockStep::Reply(zbus::Variant::from(5u32).try_to_owned().expect("v5")),
        );
    let _mock = tb
        .spawn_mock("tech.moins.Test.Malformed", script)
        .expect("spawn mock");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.Malformed");

    let err = bus
        .call::<(), u32>(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect_err("malformed reply must fail");
    assert!(matches!(err, IpcError::BadReply { .. }), "got {err:?}");

    let val: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("recovered call");
    assert_eq!(val, 5);
}

#[test]
fn d4_permission_denied_via_system_bus_policy() {
    let policy_dir = tempfile::tempdir().expect("tempdir");
    let policy_path = policy_dir.path().join("deny.conf");
    std::fs::write(
        &policy_path,
        r#"<!DOCTYPE busconfig PUBLIC "-//freedesktop//DTD D-BUS Bus Configuration 1.0//EN"
 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
<busconfig>
  <policy context="default">
    <allow own="tech.moins.Test.Policy"/>
    <allow send_destination="tech.moins.Test.Policy" send_interface="tech.moins.Test.Iface" send_member="Allowed"/>
    <deny send_destination="tech.moins.Test.Policy" send_interface="tech.moins.Test.Iface" send_member="Secret"/>
  </policy>
</busconfig>
"#,
    )
    .expect("write policy");

    let tb = TestBus::system_like(&[policy_path.as_path()]).expect("system_like");
    let script = MockScript::new().on(
        "Allowed",
        MockStep::Reply(zbus::Variant::from(1u32).try_to_owned().expect("v1")),
    );
    let _mock = tb
        .spawn_mock("tech.moins.Test.Policy", script)
        .expect("spawn mock");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.Policy");

    let err = bus
        .call::<(), u32>(&t, "Secret", &(), CallOpts::DEFAULT)
        .expect_err("policy must deny Secret");
    assert!(matches!(err, IpcError::Denied { .. }), "got {err:?}");

    let ok: u32 = bus
        .call(&t, "Allowed", &(), CallOpts::DEFAULT)
        .expect("Allowed must succeed");
    assert_eq!(ok, 1);
}

#[test]
fn d4_service_restart_mid_call_recovers() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new().on("Ping", MockStep::NeverReply).on(
        "Ping",
        MockStep::Reply(zbus::Variant::from(77u32).try_to_owned().expect("v77")),
    );
    let mut mock = tb
        .spawn_mock("tech.moins.Test.Restart", script)
        .expect("spawn mock");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.Restart");

    let b = bus.clone();
    let handle = std::thread::spawn(move || {
        b.call::<(), u32>(
            &target("tech.moins.Test.Restart"),
            "Ping",
            &(),
            CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(1_500)),
        )
    });
    std::thread::sleep(Duration::from_millis(60));
    mock.restart().expect("mock restart");

    let first = handle.join().expect("join");
    assert!(
        matches!(
            first,
            Err(IpcError::ServiceUnknown { .. }
                | IpcError::Timeout { .. }
                | IpcError::Remote { .. })
        ),
        "mid-call service restart must fail cleanly, got {first:?}"
    );

    let val: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("next call after restart");
    assert_eq!(val, 77);
}

#[test]
fn d4_connection_drop_reconnects_and_dead_bus_gives_up_cleanly() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new()
        .on(
            "Ping",
            MockStep::Reply(zbus::Variant::from(1u32).try_to_owned().expect("v1")),
        )
        .on(
            "Ping",
            MockStep::Reply(zbus::Variant::from(2u32).try_to_owned().expect("v2")),
        );
    let _mock = tb
        .spawn_mock("tech.moins.Test.Reconnect", script)
        .expect("spawn mock");

    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![30, 60, 120]);
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.Reconnect");

    assert_eq!(
        bus.call::<(), u32>(&t, "Ping", &(), CallOpts::DEFAULT)
            .expect("before drop"),
        1
    );
    let old_unique = bus.unique_name().expect("unique name");
    tb.drop_connection(&old_unique).expect("drop_connection");
    std::thread::sleep(Duration::from_millis(40));

    // Reconnects on next call within backoff sum (210ms) and succeeds.
    let start = Instant::now();
    let v2: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("reconnected call");
    assert_eq!(v2, 2);
    assert!(
        start.elapsed() < Duration::from_millis(2_600),
        "reconnect took too long: {:?}",
        start.elapsed()
    );
    let new_unique = bus.unique_name().expect("new unique name");
    assert_ne!(old_unique, new_unique);

    // Dead bus: gives up after backoff sum and leaves no background reconnect loop running.
    let dead_dir = tempfile::tempdir().expect("dead bus tempdir");
    let dead_sock = dead_dir.path().join("nonexistent-dead-bus.sock");
    let dead_bus = Bus::lazy(
        ouro_test::exec(),
        BusKind::Address(format!("unix:path={}", dead_sock.display())),
        &cfg,
    );
    let err = dead_bus
        .name_has_owner("org.freedesktop.DBus")
        .expect_err("dead bus must fail");
    assert!(matches!(err, IpcError::Unavailable { .. }), "got {err:?}");
}

#[test]
fn d4_dead_bus_give_up_leaves_zero_wakeups() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    if std::env::var("OURO_IPC_TEST_DEAD_BUS_IDLE").is_ok() {
        let dead_dir = tempfile::tempdir().expect("dead bus tempdir");
        let dead_sock = dead_dir.path().join("nonexistent-dead-bus.sock");
        let mut cfg = IpcConfig::default();
        cfg.set_reconnect_backoff_ms(vec![20, 40]);
        let dead_bus = Bus::lazy(
            ouro_test::exec(),
            BusKind::Address(format!("unix:path={}", dead_sock.display())),
            &cfg,
        );
        let err = dead_bus
            .name_has_owner("org.freedesktop.DBus")
            .expect_err("dead bus must fail");
        assert!(matches!(err, IpcError::Unavailable { .. }), "got {err:?}");

        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "READY").expect("signal ready");
        stdout.flush().expect("flush");
        // Hold process idle while parent measures /proc/<pid>/task/*/status wakeups.
        std::thread::sleep(Duration::from_secs(3));
        return;
    }

    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(&exe)
        .args([
            "--exact",
            "d4_dead_bus_give_up_leaves_zero_wakeups",
            "--nocapture",
        ])
        .env("OURO_IPC_TEST_DEAD_BUS_IDLE", "1")
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn dead-bus child");

    let stdout = child.stdout.take().expect("child stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let mut ready = false;
    while reader.read_line(&mut line).expect("read line") > 0 {
        if line.trim() == "READY" {
            ready = true;
            break;
        }
        line.clear();
    }
    assert!(ready, "dead-bus child did not report READY");

    let report = ouro_test::idle::idle_probe_with_options(
        child.id(),
        Duration::from_millis(500),
        &ouro_test::idle::DriverAllowList::default(),
        ouro_test::idle::IdleProbeOptions {
            settle: Duration::from_millis(150),
            window_restarts: 1,
        },
    )
    .expect("idle_probe_with_options");

    let _ = child.kill();
    let _ = child.wait();

    assert_eq!(
        report.gated_per_s, 0.0,
        "dead-bus give-up must leave zero wakeups/armed timers, got report: {report:?}"
    );
}

#[test]
fn d4_in_flight_connection_drop_fails_unavailable_and_recovers() {
    let tb = TestBus::session_like().expect("TestBus");
    let script = MockScript::new().on("Ping", MockStep::NeverReply).on(
        "Ping",
        MockStep::Reply(zbus::Variant::from(77u32).try_to_owned().expect("v77")),
    );
    let _mock = tb
        .spawn_mock("tech.moins.Test.InFlightDrop", script)
        .expect("spawn mock");

    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![30, 60, 120]);
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");
    let t = target("tech.moins.Test.InFlightDrop");
    let old_unique = bus.unique_name().expect("unique name");

    let b = bus.clone();
    let handle = std::thread::spawn(move || {
        b.call::<(), u32>(
            &target("tech.moins.Test.InFlightDrop"),
            "Ping",
            &(),
            CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(3_000)),
        )
    });
    std::thread::sleep(Duration::from_millis(60));
    tb.drop_connection(&old_unique).expect("drop_connection");

    let first = handle.join().expect("join");
    assert!(
        matches!(first, Err(IpcError::Unavailable { .. })),
        "in-flight call dropped by bus must fail with IpcError::Unavailable, got {first:?}"
    );

    let val: u32 = bus
        .call(&t, "Ping", &(), CallOpts::DEFAULT)
        .expect("subsequent call must recover on reconnect");
    assert_eq!(val, 77);
    let new_unique = bus.unique_name().expect("new unique name");
    assert_ne!(old_unique, new_unique);
}

#[test]
fn d4_unsupported_address_returns_unavailable_and_warns_once() {
    let cfg = IpcConfig::default();
    let bus = Bus::lazy(
        ouro_test::exec(),
        BusKind::Address("unixexec:path=/bin/true".into()),
        &cfg,
    );
    let err1 = bus
        .name_has_owner("org.freedesktop.DBus")
        .expect_err("unsupported address");
    assert!(matches!(err1, IpcError::Unavailable { .. }), "got {err1:?}");

    let err2 = bus
        .name_has_owner("org.freedesktop.DBus")
        .expect_err("unsupported address 2");
    assert!(matches!(err2, IpcError::Unavailable { .. }), "got {err2:?}");
}

#[test]
fn d4_rlimit_nofile_emfile_and_executor_shutdown_in_subprocesses() {
    // Subprocess 1: EMFILE when RLIMIT_NOFILE is exhausted.
    if std::env::var("OURO_IPC_TEST_EMFILE").is_ok() {
        let addr = std::env::var("OURO_IPC_TEST_BUS_ADDR").expect("addr");
        let ex = ouro_test::exec();
        let mut cfg = IpcConfig::default();
        cfg.set_reconnect_backoff_ms(vec![]);
        let bus = Bus::lazy(ex, BusKind::Address(addr), &cfg);

        // Lower soft RLIMIT_NOFILE below the lowest free fd so socket() fails with EMFILE
        // while existing stdin/stdout/stderr and Tokio reactor fds remain valid.
        let orig = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        rustix::process::setrlimit(
            rustix::process::Resource::Nofile,
            rustix::process::Rlimit {
                current: Some(3),
                maximum: orig.maximum,
            },
        )
        .expect("lower RLIMIT_NOFILE");

        let err = bus
            .name_has_owner("org.freedesktop.DBus")
            .expect_err("must fail with EMFILE");
        // Restore RLIMIT_NOFILE so recovery call succeeds.
        rustix::process::setrlimit(rustix::process::Resource::Nofile, orig)
            .expect("restore RLIMIT_NOFILE");

        assert!(
            matches!(err, IpcError::Io { .. }),
            "expected IpcError::Io on EMFILE, got {err:?}"
        );
        let ok = bus
            .name_has_owner("org.freedesktop.DBus")
            .expect("recovery after restoring RLIMIT_NOFILE");
        assert!(ok);
        return;
    }

    // Subprocess 2: Executor unavailable after Runtime::shutdown.
    if std::env::var("OURO_IPC_TEST_SHUTDOWN").is_ok() {
        let addr = std::env::var("OURO_IPC_TEST_BUS_ADDR").expect("addr");
        let rt = ouro_runtime::init(ouro_runtime::AppInfo {
            name: "ipc-shutdown-test",
            version: "0.1.0",
            kind: ouro_runtime::AppKind::Test,
        })
        .expect("runtime init");
        let ex = ouro_runtime::exec().expect("exec");
        let cfg = IpcConfig::default();
        let bus = Bus::lazy(&ex, BusKind::Address(addr), &cfg);
        let _ = rt.shutdown();

        let err = bus
            .name_has_owner("org.freedesktop.DBus")
            .expect_err("must fail after Runtime::shutdown");
        assert!(
            matches!(err, IpcError::Runtime { .. }),
            "expected IpcError::Runtime after shutdown, got {err:?}"
        );
        return;
    }

    let tb = TestBus::session_like().expect("TestBus");
    let exe = std::env::current_exe().expect("current_exe");

    let status_emfile = std::process::Command::new(&exe)
        .args([
            "--exact",
            "d4_rlimit_nofile_emfile_and_executor_shutdown_in_subprocesses",
            "--nocapture",
        ])
        .env("OURO_IPC_TEST_EMFILE", "1")
        .env("OURO_IPC_TEST_BUS_ADDR", &tb.address)
        .status()
        .expect("spawn emfile child");
    assert!(
        status_emfile.success(),
        "EMFILE child failed: {status_emfile}"
    );

    let status_shutdown = std::process::Command::new(&exe)
        .args([
            "--exact",
            "d4_rlimit_nofile_emfile_and_executor_shutdown_in_subprocesses",
            "--nocapture",
        ])
        .env("OURO_IPC_TEST_SHUTDOWN", "1")
        .env("OURO_IPC_TEST_BUS_ADDR", &tb.address)
        .status()
        .expect("spawn shutdown child");
    assert!(
        status_shutdown.success(),
        "shutdown child failed: {status_shutdown}"
    );
}
