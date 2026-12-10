//! R10 reentrancy matrix, one-connection-per-bus (R1), and thread census (CORE-007 acceptances 3, 4; Spike S1).

use std::sync::mpsc;
use std::time::Duration;

use ouro_ipc::{Bus, BusKind, CallOpts, IpcConfig, IpcError, Target};
use ouro_test::dbus::{MockScript, MockStep, TestBus};

fn demo_target() -> Target<'static> {
    Target {
        dest: "tech.moins.Test.R10",
        path: "/tech/moins/Test/R10",
        iface: "tech.moins.Test.R10",
        what: "r10",
    }
}

#[test]
fn r10_reentrancy_matrix_all_exec_contexts() {
    let tb = TestBus::session_like().expect("TestBus");
    let mut script = MockScript::new();
    for _ in 0..8 {
        script = script.on(
            "Ping",
            MockStep::Reply(zbus::Variant::from(7u32).try_to_owned().expect("v")),
        );
    }
    let _mock = tb
        .spawn_mock("tech.moins.Test.R10", script)
        .expect("spawn mock");

    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();
    let bus = Bus::connect(ex, BusKind::Address(tb.address.clone()), &cfg).expect("connect");

    // 1. main thread -> Ok
    let v: u32 = bus
        .call(&demo_target(), "Ping", &(), CallOpts::DEFAULT)
        .expect("main thread call");
    assert_eq!(v, 7);

    // 2. Exec::async_spawn -> IpcError::Reentrant
    let b = bus.clone();
    let res = ex
        .async_spawn("r10.async", async move {
            b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT)
        })
        .wait()
        .expect("async job wait");
    assert!(
        matches!(res, Err(IpcError::Reentrant { .. })),
        "expected Reentrant on async_spawn, got {res:?}"
    );

    // 3. Exec::block_on_local -> IpcError::Reentrant
    let b = bus.clone();
    let res = ex.block_on_local(async move {
        b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT)
    });
    assert!(
        matches!(res, Err(IpcError::Reentrant { .. })),
        "expected Reentrant inside block_on_local, got {res:?}"
    );

    // 4. Exec::blocking -> Ok
    let b = bus.clone();
    let v = ex
        .blocking("r10.blocking", move || {
            b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT)
        })
        .wait()
        .expect("blocking wait")
        .expect("blocking call");
    assert_eq!(v, 7);

    // 5. Exec::serial -> Ok
    let (tx, rx) = mpsc::channel();
    let b = bus.clone();
    let serial = ex.serial(
        "r10.serial",
        std::num::NonZeroUsize::new(4).expect("nz"),
        (),
        move |_state, batch| {
            for _ in batch.drain() {
                let r = b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT);
                let _ = tx.send(r);
            }
        },
    );
    serial.try_send(()).expect("serial send");
    let v = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("serial recv")
        .expect("serial call");
    assert_eq!(v, 7);

    // 6. Exec::cpu -> Ok
    let b = bus.clone();
    let v = ex
        .cpu("r10.cpu", move || {
            b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT)
        })
        .wait()
        .expect("cpu wait")
        .expect("cpu call");
    assert_eq!(v, 7);

    // 7. Exec::dedicated -> Ok
    let (tx, rx) = mpsc::channel();
    let b = bus.clone();
    let ded = ex
        .dedicated("r10.ded", move |_ctx| {
            let r = b.call::<(), u32>(&demo_target(), "Ping", &(), CallOpts::DEFAULT);
            let _ = tx.send(r);
        })
        .expect("dedicated spawn");
    let v = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("ded recv")
        .expect("ded call");
    assert_eq!(v, 7);
    drop(ded);
}

#[test]
fn one_connection_per_bus_and_thread_census() {
    let tb = TestBus::session_like().expect("TestBus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let bus = Bus::lazy(ex, BusKind::Address(tb.address.clone()), &cfg);
    let bus_clone_1 = bus.clone();
    let bus_clone_2 = bus.clone();

    assert!(!bus.name_has_owner("tech.moins.Test.NoSuch").expect("c0"));
    assert!(
        !bus_clone_1
            .name_has_owner("tech.moins.Test.NoSuch")
            .expect("c1")
    );
    assert!(
        !bus_clone_2
            .name_has_owner("tech.moins.Test.NoSuch")
            .expect("c2")
    );

    let names = tb
        .unique_names_of(std::process::id())
        .expect("unique_names_of");
    assert_eq!(
        names.len(),
        1,
        "expected exactly one D-Bus connection for this process, got: {names:?}"
    );
    assert_eq!(
        bus.unique_name().as_deref(),
        Some(names[0].as_str()),
        "Bus::unique_name must match daemon unique name"
    );

    // Thread census: Exec::threads() has ouro-async; /proc/self/task has zero zruntime*/zbus* threads.
    let threads = ex.threads();
    assert!(
        threads.iter().any(|t| t.name == "ouro-async"),
        "expected ouro-async in Exec::threads(): {threads:?}"
    );

    let mut proc_names = Vec::new();
    for entry in std::fs::read_dir("/proc/self/task").expect("read /proc/self/task") {
        let entry = entry.expect("dir entry");
        let comm_path = entry.path().join("comm");
        if let Ok(comm) = std::fs::read_to_string(comm_path) {
            proc_names.push(comm.trim().to_owned());
        }
    }
    for name in &proc_names {
        assert!(
            !name.starts_with("zruntime") && !name.starts_with("zbus"),
            "forbidden zruntime/zbus thread found in /proc/self/task: {name} (all: {proc_names:?})"
        );
    }
}
