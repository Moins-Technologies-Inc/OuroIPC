//! No-activation suite (R7) and explicit `Bus::start_service` allow-list checks (CORE-007 acceptance 5).

use ouro_ipc::{ACTIVATABLE, Activation, Bus, BusKind, CallOpts, IpcConfig, IpcError, Target};
use ouro_test::dbus::TestBus;

const ACTIVATABLE_NAME: &str = "tech.moins.Test.Activatable";

ouro_ipc::sync_client! {
    /// Test client targeting an activatable-but-stopped service.
    pub struct ActivatableClient on Session,
        dest = "tech.moins.Test.Activatable",
        path = "/tech/moins/Test/Activatable",
        iface = "tech.moins.Test.Activatable1",
        what = "activatable";
    prop state = "State": u32 [ro];
    prop flag = "Flag": bool [rw, set_flag];
    fn ping = "Ping"() -> u32;
}

#[test]
fn no_client_path_activates_service() {
    let tb = TestBus::session_like()
        .expect("TestBus")
        .with_activatable(ACTIVATABLE_NAME)
        .expect("with_activatable");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    let target = Target {
        dest: ACTIVATABLE_NAME,
        path: "/tech/moins/Test/Activatable",
        iface: "tech.moins.Test.Activatable1",
        what: "activatable",
    };

    assert!(
        !bus.name_has_owner(ACTIVATABLE_NAME)
            .expect("name_has_owner")
    );

    let err = bus
        .call::<(), u32>(&target, "Ping", &(), CallOpts::DEFAULT)
        .expect_err("call must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { .. }),
        "got {err:?}"
    );

    let err = bus
        .get_prop::<u32>(&target, "State")
        .expect_err("get_prop must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { .. }),
        "got {err:?}"
    );

    let err = bus.get_all(&target).expect_err("get_all must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { .. }),
        "got {err:?}"
    );

    let err = bus
        .set_prop(&target, "Flag", true, CallOpts::DEFAULT)
        .expect_err("set_prop must fail");
    assert!(
        matches!(err, IpcError::ServiceUnknown { .. }),
        "got {err:?}"
    );

    let client = ActivatableClient::new(bus.clone());
    assert!(matches!(
        client.ping(CallOpts::DEFAULT),
        Err(IpcError::ServiceUnknown { .. })
    ));
    assert!(matches!(
        client.state(),
        Err(IpcError::ServiceUnknown { .. })
    ));
    assert!(matches!(
        client.set_flag(true, CallOpts::DEFAULT),
        Err(IpcError::ServiceUnknown { .. })
    ));

    // Daemon activation log must be completely empty.
    tb.assert_no_activation()
        .expect("no client path may trigger bus activation");
}

#[test]
fn start_service_enforces_allow_list_and_explicit_user_activation() {
    let tb = TestBus::session_like()
        .expect("TestBus")
        .with_activatable(ACTIVATABLE_NAME)
        .expect("with_activatable");

    let cfg = IpcConfig::default();
    let bus = Bus::connect(
        ouro_test::exec(),
        BusKind::Address(tb.address.clone()),
        &cfg,
    )
    .expect("connect");

    assert!(ACTIVATABLE.contains(&"tech.moins.Ouro.Privileged"));

    // AllowListed refuses non-allow-listed names without touching the bus.
    let err = bus
        .start_service(ACTIVATABLE_NAME, Activation::AllowListed, "test")
        .expect_err("non-allow-listed must be refused");
    assert!(
        matches!(err, IpcError::ActivationRefused { .. }),
        "expected ActivationRefused, got {err:?}"
    );
    tb.assert_no_activation()
        .expect("refused start_service must not activate");

    // UserRequested explicitly calls StartServiceByName (our mock launcher logs & exits 1 -> Spawn error -> ServiceUnknown(Activation)).
    let err = bus
        .start_service(ACTIVATABLE_NAME, Activation::UserRequested, "test")
        .expect_err("mock launcher exits 1");
    assert!(
        matches!(
            err,
            IpcError::ServiceUnknown {
                reason: ouro_ipc::ServiceUnknownReason::Activation,
                ..
            }
        ),
        "expected ServiceUnknown(Activation), got {err:?}"
    );
    assert!(
        tb.assert_no_activation().is_err(),
        "explicit UserRequested start_service must have triggered activation"
    );
}
