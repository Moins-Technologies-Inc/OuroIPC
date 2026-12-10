//! Integration and property tests for `single_instance` (`tech.moins.Ouro.App1`) and
//! `tech.moins.Ouro.Debug1` (CORE-007 acceptances 11, 18, Slice 3).

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use ouro_ipc::{
    APP1_IFACE, APP1_PATH, Bus, BusKind, CallOpts, CommandLine, CommandReply, DEBUG1_IFACE,
    DEBUG1_PATH, Debug1, DebugHooks, Instance, IpcConfig, IpcError, NameMode, Target, TimingRow,
    decode_command_line, single_instance,
};
use ouro_test::dbus::TestBus;
use proptest::prelude::*;
use zbus::OwnedVariant;

#[test]
fn single_instance_forwards_argv_and_propagates_exit_code() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let primary_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("primary bus");
    let secondary_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("secondary bus");

    let seen_calls = Arc::new(AtomicU32::new(0));
    let seen_clone = Arc::clone(&seen_calls);
    let first = single_instance(
        &primary_bus,
        "Slice3ForwardApp",
        &[OsString::from("app"), OsString::from("--first")],
        move |cmd: CommandLine| {
            seen_clone.fetch_add(1, Ordering::SeqCst);
            let joined: Vec<String> = cmd
                .argv
                .iter()
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            CommandReply {
                exit: 42,
                stdout: format!("got:{}", joined.join(",")),
                stderr: "warn:forwarded".to_owned(),
            }
        },
    )
    .expect("primary single_instance");

    let primary_guard = match first {
        Instance::Primary(g) => g,
        Instance::Forwarded { .. } => panic!("first instance must be Primary"),
    };
    assert_eq!(primary_guard.bus_name(), "tech.moins.Ouro.Slice3ForwardApp");
    assert!(!primary_guard.quit_requested());

    let second = single_instance(
        &secondary_bus,
        "Slice3ForwardApp",
        &[
            OsString::from("app"),
            OsString::from("open"),
            OsString::from("/tmp/file"),
        ],
        |_cmd| panic!("secondary handler must never run"),
    )
    .expect("secondary single_instance");

    match second {
        Instance::Forwarded {
            exit,
            stdout,
            stderr,
        } => {
            assert_eq!(exit, 42);
            assert_eq!(stdout, "got:app,open,/tmp/file");
            assert_eq!(stderr, "warn:forwarded");
        }
        Instance::Primary(_) => panic!("second instance must be Forwarded"),
    }
    assert_eq!(seen_calls.load(Ordering::SeqCst), 1);

    // Check App1.Version property and App1.Quit() method.
    let target = Target {
        dest: "tech.moins.Ouro.Slice3ForwardApp",
        path: APP1_PATH,
        iface: APP1_IFACE,
        what: "app",
    };
    let ver: String = secondary_bus
        .get_prop(&target, "Version")
        .expect("App1.Version");
    assert!(!ver.is_empty());

    secondary_bus
        .call::<(), ()>(&target, "Quit", &(), CallOpts::DEFAULT)
        .expect("App1.Quit");
    assert!(primary_guard.quit_requested());
}

#[test]
fn single_instance_launch_race_1ms_apart_yields_exactly_one_primary() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let bus_a = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("bus_a");
    let bus_b = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("bus_b");

    let t1 = std::thread::spawn(move || {
        let inst = single_instance(
            &bus_a,
            "Slice3RaceApp",
            &[OsString::from("race"), OsString::from("a")],
            |cmd| CommandReply {
                exit: 0,
                stdout: format!("primary-a:{}", cmd.argv.len()),
                stderr: String::new(),
            },
        )
        .expect("instance a");
        if let Instance::Primary(guard) = inst {
            std::thread::sleep(Duration::from_millis(200));
            drop(guard);
            (true, None)
        } else if let Instance::Forwarded { stdout, .. } = inst {
            (false, Some(stdout))
        } else {
            unreachable!()
        }
    });

    std::thread::sleep(Duration::from_millis(1));

    let t2 = std::thread::spawn(move || {
        let inst = single_instance(
            &bus_b,
            "Slice3RaceApp",
            &[OsString::from("race"), OsString::from("b")],
            |cmd| CommandReply {
                exit: 0,
                stdout: format!("primary-b:{}", cmd.argv.len()),
                stderr: String::new(),
            },
        )
        .expect("instance b");
        if let Instance::Primary(guard) = inst {
            std::thread::sleep(Duration::from_millis(200));
            drop(guard);
            (true, None)
        } else if let Instance::Forwarded { stdout, .. } = inst {
            (false, Some(stdout))
        } else {
            unreachable!()
        }
    });

    let (a_primary, a_out) = t1.join().expect("join t1");
    let (b_primary, b_out) = t2.join().expect("join t2");

    assert_ne!(a_primary, b_primary, "exactly one instance must be Primary");
    let fwd_out = a_out.or(b_out).expect("one instance must be Forwarded");
    assert!(
        fwd_out.starts_with("primary-"),
        "forwarded output must come from primary: {fwd_out}"
    );
}

proptest! {
    #[test]
    fn command_line_proptest_arbitrary_bytes_and_oversized_rejection(
        argv in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..64), 0..16),
        cwd in proptest::collection::vec(1u8..=255u8, 1..64),
    ) {
        let opts: HashMap<String, OwnedVariant> = HashMap::new();
        let decoded = decode_command_line(argv.clone(), cwd.clone(), opts, 1_024)
            .expect("valid bytes within cap must decode");
        let roundtrip_argv: Vec<Vec<u8>> = decoded
            .argv
            .into_iter()
            .map(OsString::into_vec)
            .collect();
        prop_assert_eq!(roundtrip_argv, argv);
        prop_assert_eq!(decoded.cwd.into_os_string().into_vec(), cwd);
    }
}

#[test]
fn command_line_rejects_oversized_arg_over_dbus() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let primary_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("primary bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let _guard = single_instance(
        &primary_bus,
        "Slice3OversizedApp",
        &[OsString::from("app")],
        |_cmd| CommandReply {
            exit: 0,
            stdout: String::new(),
            stderr: String::new(),
        },
    )
    .expect("primary");

    let huge_arg = vec![b'x'; 70_000];
    let opts: HashMap<String, OwnedVariant> = HashMap::new();
    let target = Target {
        dest: "tech.moins.Ouro.Slice3OversizedApp",
        path: APP1_PATH,
        iface: APP1_IFACE,
        what: "app",
    };
    let err = cli_bus
        .call::<(Vec<Vec<u8>>, Vec<u8>, HashMap<String, OwnedVariant>), (i32, String, String)>(
            &target,
            "CommandLine",
            &(vec![huge_arg], b"/tmp".to_vec(), opts),
            CallOpts::DEFAULT,
        )
        .expect_err("oversized arg must be rejected");
    assert!(
        matches!(err, IpcError::Remote { ref name, .. } if name == "org.freedesktop.DBus.Error.InvalidArgs"),
        "expected InvalidArgs, got {err:?}"
    );
}

#[test]
fn debug1_same_uid_enforcement_and_timing_and_log_filter() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    // System bus must refuse Debug1.
    let sys_bus = Bus::lazy(ex, BusKind::System, &cfg);
    let sys_err = sys_bus
        .serve_debug(Debug1::new(
            DebugHooks::in_memory("info"),
            *cfg.max_arg_bytes(),
        ))
        .expect_err("Debug1 must be refused on System bus");
    assert!(matches!(sys_err, IpcError::Denied { .. }));

    // Session-like TestBus: same UID succeeds.
    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");
    let _name = svc_bus
        .own_name("tech.moins.Test.DebugOk", NameMode::Unique)
        .expect("own name");

    let hooks = DebugHooks::with_timing("info", || {
        vec![TimingRow {
            name: "ipc.call".to_owned(),
            count: 5,
            total_ns: 25_000,
            max_ns: 9_000,
        }]
    });
    let _served = svc_bus
        .serve_debug(Debug1::new(hooks, *cfg.max_arg_bytes()))
        .expect("serve_debug");

    let target = Target {
        dest: "tech.moins.Test.DebugOk",
        path: DEBUG1_PATH,
        iface: DEBUG1_IFACE,
        what: "debug",
    };

    let initial: String = cli_bus
        .get_prop(&target, "LogFilter")
        .expect("initial LogFilter");
    assert_eq!(initial, "info");

    cli_bus
        .call::<(&str,), ()>(
            &target,
            "SetLogFilter",
            &("ouro_ipc=debug",),
            CallOpts::DEFAULT,
        )
        .expect("SetLogFilter");
    let updated: String = cli_bus
        .get_prop(&target, "LogFilter")
        .expect("updated LogFilter");
    assert_eq!(updated, "ouro_ipc=debug");

    // Empty filter rejected as InvalidArgs.
    let bad_err = cli_bus
        .call::<(&str,), ()>(&target, "SetLogFilter", &("   ",), CallOpts::DEFAULT)
        .expect_err("empty filter must fail");
    assert!(matches!(
        bad_err,
        IpcError::Remote { ref name, .. } if name == "org.freedesktop.DBus.Error.InvalidArgs"
    ));

    let rows: Vec<(String, u64, u64, u64)> = cli_bus
        .call(&target, "Timing", &(), CallOpts::DEFAULT)
        .expect("Timing");
    assert_eq!(rows, vec![("ipc.call".to_owned(), 5, 25_000, 9_000)]);

    // Mismatched UID must be denied (AccessDenied -> IpcError::Denied).
    let denied_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("denied bus");
    let _denied_name = denied_bus
        .own_name("tech.moins.Test.DebugDenied", NameMode::Unique)
        .expect("own denied name");
    let foreign_uid = rustix::process::geteuid().as_raw().wrapping_add(1);
    let _denied_served = denied_bus
        .serve_debug(Debug1::with_expected_uid(
            foreign_uid,
            DebugHooks::in_memory("info"),
            *cfg.max_arg_bytes(),
        ))
        .expect("serve_debug foreign uid");

    let denied_target = Target {
        dest: "tech.moins.Test.DebugDenied",
        path: DEBUG1_PATH,
        iface: DEBUG1_IFACE,
        what: "debug",
    };
    let set_err = cli_bus
        .call::<(&str,), ()>(
            &denied_target,
            "SetLogFilter",
            &("debug",),
            CallOpts::DEFAULT,
        )
        .expect_err("foreign uid SetLogFilter must be denied");
    assert!(matches!(set_err, IpcError::Denied { .. }));

    let timing_err = cli_bus
        .call::<(), Vec<(String, u64, u64, u64)>>(&denied_target, "Timing", &(), CallOpts::DEFAULT)
        .expect_err("foreign uid Timing must be denied");
    assert!(matches!(timing_err, IpcError::Denied { .. }));
}
