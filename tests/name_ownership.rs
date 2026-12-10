//! Queued and replaceable name ownership tests (CORE-007 acceptance 16, R14).

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use ouro_ipc::{Bus, BusKind, Event, IpcConfig, IpcError, NameEvent, NameMode, NameState};
use ouro_test::dbus::TestBus;

const GPU_NAME: &str = "tech.moins.Test.Gpu";

#[test]
fn queued_name_three_processes_handover_under_50ms() {
    if let Ok(role) = std::env::var("OURO_IPC_TEST_QUEUED_ROLE") {
        let addr = std::env::var("OURO_IPC_TEST_BUS_ADDR").expect("addr");
        let bus = Bus::connect(
            ouro_test::exec(),
            BusKind::Address(addr),
            &IpcConfig::default(),
        )
        .expect("connect");

        let guard = bus
            .own_name(GPU_NAME, NameMode::Queued)
            .expect("own_name Queued");

        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "STATE:{:?}", guard.state()).expect("write state");
        stdout.flush().expect("flush");

        if role == "owner1" {
            // Wait until parent tells us to exit (stdin EOF).
            let mut buf = String::new();
            let _ = std::io::stdin().read_line(&mut buf);
            return;
        }

        // Queued process: wait for NameEvent::Acquired, verify state() == Owner, report elapsed!
        loop {
            let ev = guard
                .events()
                .recv_timeout(Duration::from_secs(5))
                .expect("recv")
                .expect("expected event");
            if matches!(ev, Event::Name(NameEvent::Acquired)) {
                assert_eq!(guard.state(), NameState::Owner);
                writeln!(stdout, "ACQUIRED").expect("write acquired");
                stdout.flush().expect("flush");
                break;
            }
        }
        // Hold ownership until parent closes stdin.
        let mut buf = String::new();
        let _ = std::io::stdin().read_line(&mut buf);
        return;
    }

    let tb = TestBus::session_like().expect("TestBus");
    let exe = std::env::current_exe().expect("current_exe");

    let spawn_role = |role: &str| {
        let mut child = Command::new(&exe)
            .args([
                "--exact",
                "queued_name_three_processes_handover_under_50ms",
                "--nocapture",
            ])
            .env("OURO_IPC_TEST_QUEUED_ROLE", role)
            .env("OURO_IPC_TEST_BUS_ADDR", &tb.address)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn queued child");
        let stdout = child.stdout.take().expect("stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let mut state_line = None;
        while reader.read_line(&mut line).expect("read") > 0 {
            if let Some(rest) = line.trim().strip_prefix("STATE:") {
                state_line = Some(rest.to_owned());
                break;
            }
            line.clear();
        }
        (child, reader, state_line.expect("STATE line"))
    };

    let (mut p1, _r1, s1) = spawn_role("owner1");
    assert_eq!(s1, "Owner", "first process must be Owner");

    let (mut p2, mut r2, s2) = spawn_role("queued2");
    assert_eq!(s2, "InQueue", "second process must be InQueue");

    let (mut p3, mut r3, s3) = spawn_role("queued3");
    assert_eq!(s3, "InQueue", "third process must be InQueue");

    // Release process 1 by closing its stdin so it exits cleanly.
    let handover1_start = Instant::now();
    drop(p1.stdin.take());
    let _ = p1.wait();

    // Process 2 must receive NameEvent::Acquired within 50ms.
    let mut line2 = String::new();
    let mut p2_acquired = false;
    while r2.read_line(&mut line2).expect("read p2") > 0 {
        if line2.trim() == "ACQUIRED" {
            p2_acquired = true;
            break;
        }
        line2.clear();
    }
    let handover1_elapsed = handover1_start.elapsed();
    assert!(p2_acquired, "process 2 did not acquire name");
    assert!(
        handover1_elapsed < Duration::from_millis(50),
        "queued handover took {handover1_elapsed:?} (limit 50ms)"
    );

    // Release process 2 -> process 3 must receive NameEvent::Acquired within 50ms.
    let handover2_start = Instant::now();
    drop(p2.stdin.take());
    let _ = p2.wait();

    let mut line3 = String::new();
    let mut p3_acquired = false;
    while r3.read_line(&mut line3).expect("read p3") > 0 {
        if line3.trim() == "ACQUIRED" {
            p3_acquired = true;
            break;
        }
        line3.clear();
    }
    let handover2_elapsed = handover2_start.elapsed();
    assert!(p3_acquired, "process 3 did not acquire name");
    assert!(
        handover2_elapsed < Duration::from_millis(50),
        "second queued handover took {handover2_elapsed:?} (limit 50ms)"
    );

    drop(p3.stdin.take());
    let _ = p3.wait();
}

#[test]
fn replaceable_owner_receives_name_lost_when_replaced() {
    let tb = TestBus::session_like().expect("TestBus");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let name = "tech.moins.Test.Replaceable";
    let guard = bus
        .own_name(name, NameMode::Replaceable)
        .expect("own_name Replaceable");
    assert_eq!(guard.state(), NameState::Owner);

    // A second connection requests the same name with REPLACE_EXISTING.
    let replacer = tb.connect().expect("replacer");
    ouro_test::exec()
        .run(
            async move {
                use zbus::fdo::RequestNameFlags;
                replacer
                    .request_name_with_flags(
                        name,
                        RequestNameFlags::REPLACE_EXISTING | RequestNameFlags::DO_NOT_QUEUE,
                    )
                    .await
                    .expect("replace existing");
            },
            Duration::from_secs(5),
        )
        .expect("replace run");

    let mut saw_lost = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Some(ev) = guard
            .events()
            .recv_timeout(Duration::from_millis(200))
            .expect("recv")
            && matches!(ev, Event::Name(NameEvent::Lost))
        {
            saw_lost = true;
            break;
        }
    }
    assert!(saw_lost, "Replaceable owner must receive NameEvent::Lost");
    assert_eq!(guard.state(), NameState::Lost);
}

#[test]
fn immediate_grant_does_not_miss_acquired_event() {
    let tb = TestBus::session_like().expect("TestBus");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let name = "tech.moins.Test.ImmediateGrant";
    let guard = bus
        .own_name(name, NameMode::Queued)
        .expect("own_name Queued");
    assert_eq!(guard.state(), NameState::Owner);

    // Subscriptions were installed before RequestName, so the initial NameAcquired is not missed.
    let ev = guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv")
        .expect("expected initial NameEvent::Acquired");
    assert!(
        matches!(ev, Event::Name(NameEvent::Acquired)),
        "expected NameEvent::Acquired, got {ev:?}"
    );
}

#[test]
fn unique_mode_rejects_second_owner() {
    let tb = TestBus::session_like().expect("TestBus");
    let bus1 = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect 1");
    let bus2 = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect 2");

    let name = "tech.moins.Test.UniqueOnly";
    let _g1 = bus1.own_name(name, NameMode::Unique).expect("first unique");
    let err = bus2
        .own_name(name, NameMode::Unique)
        .expect_err("second unique must fail");
    assert!(
        matches!(err, IpcError::NameExists { .. }),
        "expected NameExists, got {err:?}"
    );
}

#[test]
fn name_guard_disconnect_and_reconnect_marks_lost_before_reconnected() {
    let tb = TestBus::session_like().expect("TestBus");
    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![20, 40]);

    let bus1 = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect 1");
    let bus2 = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect 2");

    let name = "tech.moins.Test.DisconnectLost";
    let guard1 = bus1.own_name(name, NameMode::Unique).expect("own 1");
    assert_eq!(guard1.state(), NameState::Owner);

    let init_ev = guard1
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv initial")
        .expect("expected initial Acquired");
    assert!(matches!(init_ev, Event::Name(NameEvent::Acquired)));

    let old_unique = bus1.unique_name().expect("old unique");
    tb.drop_connection(&old_unique).expect("drop bus1");
    std::thread::sleep(Duration::from_millis(50));

    let _guard2 = bus2
        .own_name(name, NameMode::Unique)
        .expect("bus2 must acquire name after bus1 disconnects");

    assert!(bus1.name_has_owner(name).expect("bus1 reconnect"));

    assert_eq!(
        guard1.state(),
        NameState::Lost,
        "guard1 must transition to NameState::Lost on disconnect/reconnect"
    );

    let first = guard1
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv first")
        .expect("expected NameEvent::Lost");
    assert!(
        matches!(first, Event::Name(NameEvent::Lost)),
        "Event::Name(NameEvent::Lost) must precede Event::Reconnected, got {first:?}"
    );

    let second = guard1
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv second")
        .expect("expected Event::Reconnected");
    assert!(
        matches!(second, Event::Reconnected),
        "expected Event::Reconnected after NameEvent::Lost, got {second:?}"
    );
}

#[test]
fn name_guard_reacquire_after_disconnect_retains_owner_and_keeps_old_lost() {
    let tb = TestBus::session_like().expect("TestBus");
    let mut cfg = IpcConfig::default();
    cfg.set_reconnect_backoff_ms(vec![20, 40]);

    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let name = "tech.moins.Test.ReacquireAfterDisconnect";
    let old_guard = bus.own_name(name, NameMode::Unique).expect("own initial");
    assert_eq!(old_guard.state(), NameState::Owner);

    let init_ev = old_guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv initial")
        .expect("expected initial Acquired");
    assert!(matches!(init_ev, Event::Name(NameEvent::Acquired)));

    let old_unique = bus.unique_name().expect("old unique");
    tb.drop_connection(&old_unique).expect("drop bus");
    std::thread::sleep(Duration::from_millis(50));

    assert!(!bus.name_has_owner(name).expect("bus reconnect"));

    let first = old_guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv lost")
        .expect("expected NameEvent::Lost");
    assert!(matches!(first, Event::Name(NameEvent::Lost)));

    let second = old_guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv reconnected")
        .expect("expected Event::Reconnected");
    assert!(matches!(second, Event::Reconnected));
    assert_eq!(old_guard.state(), NameState::Lost);

    let new_guard = bus.own_name(name, NameMode::Unique).expect("re-own Unique");
    assert_eq!(new_guard.state(), NameState::Owner);
    let re_ev = new_guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv re-acquired")
        .expect("expected new_guard NameEvent::Acquired");
    assert!(matches!(re_ev, Event::Name(NameEvent::Acquired)));

    assert_eq!(
        old_guard.state(),
        NameState::Lost,
        "old_guard state must stay Lost after re-acquiring on reconnected bus"
    );
    assert!(
        old_guard
            .events()
            .recv_timeout(Duration::from_millis(100))
            .expect("recv old")
            .is_none(),
        "old_guard must not receive new_guard's NameAcquired event"
    );

    drop(old_guard);
    assert!(
        bus.name_has_owner(name).expect("name_has_owner"),
        "name must still have an owner after dropping old_guard"
    );
    assert_eq!(
        new_guard.state(),
        NameState::Owner,
        "new_guard must remain Owner after dropping old_guard"
    );
    assert!(
        new_guard
            .events()
            .recv_timeout(Duration::from_millis(100))
            .expect("recv new")
            .is_none(),
        "new_guard must not receive NameEvent::Lost after dropping old_guard"
    );
}

#[test]
fn replaceable_lost_then_requeued_transitions_in_queue_to_owner_when_replacer_releases() {
    let tb = TestBus::session_like().expect("TestBus");
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &IpcConfig::default(),
    )
    .expect("connect");

    let name = "tech.moins.Test.ReplaceableRequeue";
    let mut guard = bus
        .own_name(name, NameMode::Replaceable)
        .expect("own_name Replaceable");
    assert_eq!(guard.state(), NameState::Owner);

    let replacer = tb.connect().expect("replacer");
    let replacer_req = replacer.clone();
    ouro_test::exec()
        .run(
            async move {
                use zbus::fdo::RequestNameFlags;
                replacer_req
                    .request_name_with_flags(
                        name,
                        RequestNameFlags::REPLACE_EXISTING | RequestNameFlags::DO_NOT_QUEUE,
                    )
                    .await
                    .expect("replace existing");
            },
            Duration::from_secs(5),
        )
        .expect("replace run");

    let mut saw_lost = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Some(ev) = guard
            .events()
            .recv_timeout(Duration::from_millis(200))
            .expect("recv")
            && matches!(ev, Event::Name(NameEvent::Lost))
        {
            saw_lost = true;
            break;
        }
    }
    assert!(saw_lost, "Replaceable owner must receive NameEvent::Lost");
    assert_eq!(guard.state(), NameState::Lost);

    guard = bus
        .own_name(name, NameMode::Queued)
        .expect("re-queue after Lost");
    assert_eq!(guard.state(), NameState::InQueue);

    let replacer_rel = replacer.clone();
    ouro_test::exec()
        .run(
            async move {
                replacer_rel
                    .release_name(name)
                    .await
                    .expect("replacer release_name");
            },
            Duration::from_secs(5),
        )
        .expect("release run");

    let ev = guard
        .events()
        .recv_timeout(Duration::from_secs(2))
        .expect("recv acquired")
        .expect("expected NameEvent::Acquired after replacer released");
    assert!(
        matches!(ev, Event::Name(NameEvent::Acquired)),
        "expected NameEvent::Acquired, got {ev:?}"
    );
    assert_eq!(guard.state(), NameState::Owner);
}
