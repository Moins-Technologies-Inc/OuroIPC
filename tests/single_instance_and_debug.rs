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
    let all_ok = cli_bus
        .get_all(&target)
        .expect("same uid Debug1 GetAll must succeed");
    assert!(
        all_ok.contains_key("LogFilter"),
        "same uid Debug1 GetAll must include LogFilter: {all_ok:?}"
    );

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

    // Foreign UID must also be denied on LogFilter property and GetAll (T1-F2/T2-F6).
    let prop_err = cli_bus
        .get_prop::<String>(&denied_target, "LogFilter")
        .expect_err("foreign uid LogFilter must be denied");
    assert!(
        matches!(prop_err, IpcError::Denied { .. }),
        "expected Denied for foreign uid LogFilter, got {prop_err:?}"
    );

    let all_res = cli_bus.get_all(&denied_target);
    match all_res {
        Err(IpcError::Denied { .. }) => {}
        Ok(props) => assert!(
            !props.contains_key("LogFilter"),
            "foreign uid GetAll on Debug1 must not expose LogFilter: {props:?}"
        ),
        other => panic!("unexpected foreign uid Debug1 GetAll result: {other:?}"),
    }

    // P2P (no bus credentials): LogFilter Get must fail closed with Denied, and GetAll must not expose LogFilter.
    let (p2p_srv, p2p_cli) = ouro_test::dbus::p2p_pair(ex).expect("p2p pair");
    let (p2p_get_err, p2p_all_res) = ex
        .run(
            async move {
                p2p_srv
                    .object_server()
                    .at(
                        DEBUG1_PATH,
                        Debug1::new(DebugHooks::in_memory("info"), 65_536),
                    )
                    .await
                    .expect("serve Debug1 on p2p");
                let get_res = p2p_cli
                    .call_method(
                        None::<&str>,
                        DEBUG1_PATH,
                        Some("org.freedesktop.DBus.Properties"),
                        "Get",
                        &(DEBUG1_IFACE, "LogFilter"),
                    )
                    .await
                    .map(|_| ());
                let all_res = p2p_cli
                    .call_method(
                        None::<&str>,
                        DEBUG1_PATH,
                        Some("org.freedesktop.DBus.Properties"),
                        "GetAll",
                        &(DEBUG1_IFACE,),
                    )
                    .await
                    .and_then(|msg| msg.body().deserialize::<HashMap<String, OwnedVariant>>());
                drop(p2p_srv);
                (get_res, all_res)
            },
            Duration::from_secs(3),
        )
        .expect("run p2p debug props");
    let mapped_get = ouro_ipc::map_zbus_error(
        &p2p_get_err.expect_err("p2p LogFilter Get must be denied"),
        "debug",
        ouro_ipc::BusLabel::Address,
        Some(DEBUG1_IFACE),
    );
    assert!(
        matches!(mapped_get, IpcError::Denied { .. }),
        "expected Denied for p2p LogFilter Get, got {mapped_get:?}"
    );
    match p2p_all_res {
        Ok(props) => assert!(
            !props.contains_key("LogFilter"),
            "p2p Debug1 GetAll must not expose LogFilter: {props:?}"
        ),
        Err(err) => {
            let mapped_all = ouro_ipc::map_zbus_error(
                &err,
                "debug",
                ouro_ipc::BusLabel::Address,
                Some(DEBUG1_IFACE),
            );
            assert!(
                matches!(mapped_all, IpcError::Denied { .. }),
                "expected Denied for p2p Debug1 GetAll, got {mapped_all:?}"
            );
        }
    }

    // Bus::serve must NOT bypass Debug1 guards (System bus, debug_interface=false, wrong path).
    let sys_serve_err = sys_bus
        .serve(
            DEBUG1_PATH,
            Debug1::new(DebugHooks::in_memory("info"), *cfg.max_arg_bytes()),
            ouro_ipc::Version::new(1, 0, &[]),
        )
        .expect_err("Bus::serve(Debug1) must be denied on System bus");
    assert!(matches!(sys_serve_err, IpcError::Denied { .. }));

    let mut disabled_cfg = IpcConfig::default();
    disabled_cfg.set_debug_interface(false);
    let disabled_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &disabled_cfg)
        .expect("disabled bus");
    let disabled_err = disabled_bus
        .serve(
            DEBUG1_PATH,
            Debug1::new(DebugHooks::in_memory("info"), *disabled_cfg.max_arg_bytes()),
            ouro_ipc::Version::new(1, 0, &[]),
        )
        .expect_err("Bus::serve(Debug1) must be denied when debug_interface=false");
    assert!(matches!(disabled_err, IpcError::Denied { .. }));

    let wrong_path_err = svc_bus
        .serve(
            "/tech/moins/Ouro/NotDebug",
            Debug1::new(DebugHooks::in_memory("info"), *cfg.max_arg_bytes()),
            ouro_ipc::Version::new(1, 0, &[]),
        )
        .expect_err("Bus::serve(Debug1) at wrong path must be denied");
    assert!(matches!(wrong_path_err, IpcError::Denied { .. }));
}

#[test]
fn decode_command_line_bounds_and_env_allowlist() {
    // Oversized cwd rejected (kills M15).
    let cwd_err = decode_command_line(
        vec![b"app".to_vec()],
        vec![b'a'; 1_025],
        HashMap::new(),
        1_024,
    )
    .expect_err("oversized cwd must be rejected");
    assert!(matches!(
        cwd_err,
        IpcError::InvalidTarget { field: "cwd", .. }
    ));

    // Oversized options key rejected before pushing to unknown_keys (T1-F3/T2-F5).
    let mut big_key_opts = HashMap::new();
    big_key_opts.insert(
        "k".repeat(1_025),
        zbus::Variant::from("v").try_into_owned().expect("val"),
    );
    let key_err = decode_command_line(vec![b"app".to_vec()], b"/tmp".to_vec(), big_key_opts, 1_024)
        .expect_err("oversized option key must be rejected");
    assert!(matches!(
        key_err,
        IpcError::InvalidTarget {
            field: "options",
            ..
        }
    ));

    // Cumulative argv bytes exceeding cap rejected even when each element <= cap.
    let many_bytes_argv: Vec<Vec<u8>> = (0..20).map(|_| vec![b'a'; 100]).collect();
    let total_err = decode_command_line(many_bytes_argv, b"/tmp".to_vec(), HashMap::new(), 1_024)
        .expect_err("cumulative argv bytes > cap must be rejected");
    assert!(matches!(
        total_err,
        IpcError::InvalidTarget { field: "argv", .. }
    ));

    // Many empty argv elements exceeding cap rejected.
    let many_elems_argv: Vec<Vec<u8>> = (0..1_025).map(|_| Vec::new()).collect();
    let count_err = decode_command_line(many_elems_argv, b"/tmp".to_vec(), HashMap::new(), 1_024)
        .expect_err("argv element count > cap must be rejected");
    assert!(matches!(
        count_err,
        IpcError::InvalidTarget { field: "argv", .. }
    ));

    // Non-allowlisted env vars dropped while allowlisted ones kept (kills M9).
    let mut env_map = HashMap::new();
    env_map.insert("WAYLAND_DISPLAY".to_owned(), "wayland-0".to_owned());
    env_map.insert("LD_PRELOAD".to_owned(), "/tmp/evil.so".to_owned());
    env_map.insert("SECRET_TOKEN".to_owned(), "s3cr3t".to_owned());
    let mut env_opts = HashMap::new();
    env_opts.insert(
        "env".to_owned(),
        zbus::Variant::from(env_map).try_into_owned().expect("env"),
    );
    let decoded = decode_command_line(vec![b"app".to_vec()], b"/tmp".to_vec(), env_opts, 1_024)
        .expect("valid env options must decode");
    assert_eq!(
        decoded.env.get("WAYLAND_DISPLAY").map(String::as_str),
        Some("wayland-0")
    );
    assert!(!decoded.env.contains_key("LD_PRELOAD"));
    assert!(!decoded.env.contains_key("SECRET_TOKEN"));

    // Oversized env key rejected.
    let mut big_env_map = HashMap::new();
    big_env_map.insert("E".repeat(1_025), "v".to_owned());
    let mut big_env_opts = HashMap::new();
    big_env_opts.insert(
        "env".to_owned(),
        zbus::Variant::from(big_env_map)
            .try_into_owned()
            .expect("big env"),
    );
    let env_key_err =
        decode_command_line(vec![b"app".to_vec()], b"/tmp".to_vec(), big_env_opts, 1_024)
            .expect_err("oversized env key must be rejected");
    assert!(matches!(
        env_key_err,
        IpcError::InvalidTarget { field: "env", .. }
    ));
}
