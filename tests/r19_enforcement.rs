//! Integration tests for R19 privileged-call origin enforcement (CORE-007 acceptance 17,
//! F22, F30, R3-m1, R75-1).

use std::ffi::OsString;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use ouro_ipc::{
    Activation, Bus, BusKind, CallOpts, CommandReply, Instance, IpcConfig, IpcError, NameMode,
    Origin, Target, Version, current_origin, r19, single_instance,
};
use ouro_test::dbus::TestBus;
use zbus::interface;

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

    #[zbus(property)]
    fn status(&self) -> String {
        self.query_hits.fetch_add(1, Ordering::SeqCst);
        "ready".to_owned()
    }

    #[zbus(property)]
    fn set_status(&self, _val: String) {
        self.apply_hits.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn r19_full_acceptance_17_suite() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let helper_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("helper bus");
    let _helper_name = helper_bus
        .own_name(r19::PRIVILEGED_DEST, NameMode::Unique)
        .expect("own privileged dest");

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

    let priv_target = Target {
        dest: r19::PRIVILEGED_DEST,
        path: "/tech/moins/Ouro/Privileged",
        iface: "tech.moins.Ouro.Privileged1",
        what: "privileged",
    };

    // Local origin succeeds for everything.
    assert_eq!(current_origin(), Origin::Local);
    let local_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("local bus");
    let _: String = local_bus
        .call(&priv_target, "Apply", &("plan-0",), CallOpts::DEFAULT)
        .expect("local Apply succeeds");
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);

    let primary_bus =
        Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("primary bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let handler_bus = primary_bus.clone();
    let handler_exec = ex.clone();
    let helper_unique = helper_bus
        .unique_name()
        .expect("helper bus must have unique name");
    let _primary = single_instance(
        &primary_bus,
        "Slice3R19App",
        &[OsString::from("r19")],
        move |cmd| {
            let mode = cmd
                .argv
                .get(1)
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            let target = Target {
                dest: r19::PRIVILEGED_DEST,
                path: "/tech/moins/Ouro/Privileged",
                iface: "tech.moins.Ouro.Privileged1",
                what: "privileged",
            };
            match mode.as_str() {
                "unregistered" => {
                    assert_eq!(current_origin(), Origin::Forwarded);
                    let r1 = handler_bus.call::<(&str,), String>(
                        &target,
                        "Query",
                        &("k",),
                        CallOpts::DEFAULT,
                    );
                    let r2 = handler_bus.call::<(&str,), String>(
                        &target,
                        "Apply",
                        &("p",),
                        CallOpts::DEFAULT,
                    );
                    let r3 = handler_bus.call::<(&str,), bool>(
                        &target,
                        "CancelJob",
                        &("j",),
                        CallOpts::DEFAULT,
                    );
                    let r4 = handler_bus.call::<(), String>(
                        &target,
                        "InteractiveAction",
                        &(),
                        CallOpts::interactive(),
                    );
                    let r5 = handler_bus.start_service(
                        r19::PRIVILEGED_DEST,
                        Activation::AllowListed,
                        "privileged",
                    );
                    assert!(matches!(r1, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(r2, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(r3, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(r4, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(r5, Err(IpcError::ForwardedPrivileged { .. })));
                    CommandReply {
                        exit: 0,
                        stdout: "unregistered-ok".into(),
                        stderr: String::new(),
                    }
                }
                "registered" => {
                    assert_eq!(current_origin(), Origin::Forwarded);
                    let q: String = handler_bus
                        .call(&target, "Query", &("ok",), CallOpts::DEFAULT)
                        .expect("registered read-only Query must succeed");
                    let r_apply = handler_bus.call::<(&str,), String>(
                        &target,
                        "Apply",
                        &("p",),
                        CallOpts::DEFAULT,
                    );
                    let r_cancel = handler_bus.call::<(&str,), bool>(
                        &target,
                        "CancelJob",
                        &("j",),
                        CallOpts::DEFAULT,
                    );
                    let r_inter = handler_bus.call::<(), String>(
                        &target,
                        "InteractiveAction",
                        &(),
                        CallOpts::interactive(),
                    );
                    let r_start = handler_bus.start_service(
                        r19::PRIVILEGED_DEST,
                        Activation::AllowListed,
                        "privileged",
                    );
                    assert!(matches!(r_apply, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(
                        r_cancel,
                        Err(IpcError::ForwardedPrivileged { .. })
                    ));
                    assert!(matches!(r_inter, Err(IpcError::ForwardedPrivileged { .. })));
                    assert!(matches!(r_start, Err(IpcError::ForwardedPrivileged { .. })));
                    CommandReply {
                        exit: 0,
                        stdout: q,
                        stderr: String::new(),
                    }
                }
                "block_on_local" => {
                    let b = handler_bus.clone();
                    let (r_apply, r_inter) = handler_exec.block_on_local(async move {
                        assert!(ouro_runtime::on_async_worker());
                        assert_eq!(current_origin(), Origin::Forwarded);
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
                    CommandReply {
                        exit: 0,
                        stdout: "block-on-local-ok".into(),
                        stderr: String::new(),
                    }
                }
                "async_spawn" => {
                    let b = handler_bus.clone();
                    let job = handler_exec.async_spawn("r19.spawned", async move {
                        let orig = current_origin();
                        let res =
                            b.call::<(&str,), String>(&target, "Query", &("x",), CallOpts::DEFAULT);
                        (orig, res)
                    });
                    let (orig, res) = handler_exec
                        .block_on_local(async move { job.await })
                        .expect("join job");
                    assert_eq!(orig, Origin::Local);
                    assert!(matches!(res, Err(IpcError::Reentrant { .. })));
                    CommandReply {
                        exit: 0,
                        stdout: "async-spawn-ok".into(),
                        stderr: String::new(),
                    }
                }
                "with_bypass" => {
                    assert_eq!(current_origin(), Origin::Forwarded);
                    let r_with = handler_bus.with(CallOpts::DEFAULT, |conn| async move {
                        let msg = conn
                            .call_method(
                                Some(r19::PRIVILEGED_DEST),
                                "/tech/moins/Ouro/Privileged",
                                Some("tech.moins.Ouro.Privileged1"),
                                "Apply",
                                &("bypass",),
                            )
                            .await?;
                        msg.body().deserialize::<String>()
                    });
                    assert!(
                        matches!(r_with, Err(IpcError::ForwardedPrivileged { .. })),
                        "Bus::with must be refused unconditionally under Origin::Forwarded, got {r_with:?}"
                    );
                    CommandReply {
                        exit: 0,
                        stdout: "with-refused".into(),
                        stderr: String::new(),
                    }
                }
                "unique_dest" => {
                    assert_eq!(current_origin(), Origin::Forwarded);
                    let unique_target = Target {
                        dest: helper_unique.as_str(),
                        path: "/tech/moins/Ouro/Privileged",
                        iface: "tech.moins.Ouro.Privileged1",
                        what: "privileged",
                    };
                    let r_call = handler_bus.call::<(&str,), String>(
                        &unique_target,
                        "Apply",
                        &("via-unique",),
                        CallOpts::DEFAULT,
                    );
                    let r_get = handler_bus.get_prop::<String>(&unique_target, "Status");
                    let r_all = handler_bus.get_all(&unique_target);
                    let r_set = handler_bus.set_prop(
                        &unique_target,
                        "Status",
                        "pwned",
                        CallOpts::DEFAULT,
                    );
                    assert!(
                        matches!(r_call, Err(IpcError::ForwardedPrivileged { .. })),
                        "unique-name call must be refused, got {r_call:?}"
                    );
                    assert!(
                        matches!(r_get, Err(IpcError::ForwardedPrivileged { .. })),
                        "unique-name get_prop must be refused, got {r_get:?}"
                    );
                    assert!(
                        matches!(r_all, Err(IpcError::ForwardedPrivileged { .. })),
                        "unique-name get_all must be refused, got {r_all:?}"
                    );
                    assert!(
                        matches!(r_set, Err(IpcError::ForwardedPrivileged { .. })),
                        "unique-name set_prop must be refused, got {r_set:?}"
                    );
                    CommandReply {
                        exit: 0,
                        stdout: "unique-refused".into(),
                        stderr: String::new(),
                    }
                }
                "panic" => {
                    panic!("intentional handler panic to verify origin drop guard");
                }
                _ => CommandReply {
                    exit: 1,
                    stdout: String::new(),
                    stderr: "unknown".into(),
                },
            }
        },
    )
    .expect("primary");

    // Step 1: Unregistered fails closed.
    let res1 = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("unregistered")],
        |_| unreachable!(),
    )
    .expect("unregistered forward");
    assert!(matches!(
        res1,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "unregistered-ok"
    ));
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);
    assert_eq!(cancel_hits.load(Ordering::SeqCst), 0);
    assert_eq!(query_hits.load(Ordering::SeqCst), 0);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // Step 2: Registering Apply or CancelJob fails with R19Conflict (F30).
    let bad_apply = r19::register(r19::PRIVILEGED_DEST, &["Query", "Apply"]);
    assert!(matches!(
        bad_apply,
        Err(IpcError::R19Conflict { dest, .. }) if dest == r19::PRIVILEGED_DEST
    ));
    let bad_cancel = r19::register(r19::PRIVILEGED_DEST, &["Query", "CancelJob"]);
    assert!(matches!(
        bad_cancel,
        Err(IpcError::R19Conflict { dest, .. }) if dest == r19::PRIVILEGED_DEST
    ));

    // Step 3: Valid registration succeeds; idempotent same-list succeeds; conflicting list fails.
    r19::register(r19::PRIVILEGED_DEST, &["Query"]).expect("valid register");
    r19::register(r19::PRIVILEGED_DEST, &["Query"]).expect("idempotent register");
    let conflict = r19::register(r19::PRIVILEGED_DEST, &["Query", "Plan"]);
    assert!(matches!(conflict, Err(IpcError::R19Conflict { .. })));

    // Step 4: Registered Query succeeds; Apply/CancelJob/interactive/start_service still refused.
    let res2 = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("registered")],
        |_| unreachable!(),
    )
    .expect("registered forward");
    assert!(matches!(
        res2,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "val:ok"
    ));
    assert_eq!(query_hits.load(Ordering::SeqCst), 1);
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);
    assert_eq!(cancel_hits.load(Ordering::SeqCst), 0);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // Step 5: block_on_local inside forwarded handler gets ForwardedPrivileged (R3-m1/R75-1).
    let res3 = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("block_on_local")],
        |_| unreachable!(),
    )
    .expect("block_on_local forward");
    assert!(matches!(
        res3,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "block-on-local-ok"
    ));
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);
    assert_eq!(interactive_hits.load(Ordering::SeqCst), 0);

    // Step 6: async_spawn from forwarded handler sees Local and gets Reentrant.
    let res4 = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("async_spawn")],
        |_| unreachable!(),
    )
    .expect("async_spawn forward");
    assert!(matches!(
        res4,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "async-spawn-ok"
    ));

    // Step 6b: Bus::with is unconditionally refused under Origin::Forwarded (T2-F1/T1-F5).
    let res_with = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("with_bypass")],
        |_| unreachable!(),
    )
    .expect("with_bypass forward");
    assert!(matches!(
        res_with,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "with-refused"
    ));
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);

    // Step 6c: Unique-name destination (:1.N) is refused across call/get_prop/get_all/set_prop (T2-F2).
    let res_unique = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("unique_dest")],
        |_| unreachable!(),
    )
    .expect("unique_dest forward");
    assert!(matches!(
        res_unique,
        Instance::Forwarded {
            exit: 0,
            ref stdout,
            ..
        } if stdout == "unique-refused"
    ));
    assert_eq!(apply_hits.load(Ordering::SeqCst), 1);
    assert_eq!(query_hits.load(Ordering::SeqCst), 1);

    // Step 7: Panic inside forwarded handler resets thread-local origin to Local.
    let panic_res = single_instance(
        &cli_bus,
        "Slice3R19App",
        &[OsString::from("r19"), OsString::from("panic")],
        |_| unreachable!(),
    );
    assert!(
        panic_res.is_err(),
        "panicking handler must reply with error"
    );

    // Verify blocking pool threads all see Origin::Local after the panic.
    for _ in 0..8 {
        let job = ex.blocking("r19.post_panic_check", current_origin);
        let orig = ex
            .run(async move { job.await }, std::time::Duration::from_secs(2))
            .expect("run")
            .expect("job");
        assert_eq!(
            orig,
            Origin::Local,
            "origin marker leaked after handler panic"
        );
    }
}
