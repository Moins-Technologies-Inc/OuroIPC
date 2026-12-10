//! Introspection XML golden & `zbus_xml` backward-compatibility tests for
//! `Meta1`, `App1`, and `Debug1` (CORE-007 acceptance 10, Slice 3).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;

use ouro_ipc::{
    APP1_IFACE, APP1_PATH, Bus, BusKind, CallOpts, CommandReply, DEBUG1_IFACE, DEBUG1_PATH, Debug1,
    DebugHooks, IpcConfig, META1_IFACE, NameMode, Target, single_instance,
};
use ouro_test::dbus::TestBus;
use zbus_xml::{ArgDirection, Interface, Node};

fn parse_interface(xml: &str, expected_name: &str) -> Interface<'static> {
    let node = Node::from_reader(xml.as_bytes()).expect("parse introspection xml");
    node.interfaces()
        .iter()
        .find(|i| i.name().as_str() == expected_name)
        .cloned()
        .map(Interface::into_owned)
        .unwrap_or_else(|| panic!("interface {expected_name} not found in XML:\n{xml}"))
}

fn check_compat(golden: &Interface<'_>, current: &Interface<'_>) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();

    if golden.name() != current.name() {
        errors.push(format!(
            "interface name changed: {} -> {}",
            golden.name(),
            current.name()
        ));
    }

    let cur_methods: BTreeMap<_, _> = current
        .methods()
        .map(|m| (m.name().as_str().to_owned(), m))
        .collect();
    for gm in golden.methods() {
        let mname = gm.name();
        let Some(cm) = cur_methods.get(mname.as_str()) else {
            errors.push(format!("removed method {mname}"));
            continue;
        };
        let g_args: Vec<_> = gm
            .args()
            .iter()
            .map(|a| {
                (
                    a.direction().unwrap_or(ArgDirection::In),
                    a.ty().to_string(),
                )
            })
            .collect();
        let c_args: Vec<_> = cm
            .args()
            .iter()
            .map(|a| {
                (
                    a.direction().unwrap_or(ArgDirection::In),
                    a.ty().to_string(),
                )
            })
            .collect();
        if g_args != c_args {
            errors.push(format!(
                "method {mname} signature changed: {g_args:?} -> {c_args:?}"
            ));
        }
    }

    let cur_props: BTreeMap<_, _> = current
        .properties()
        .map(|p| (p.name().as_str().to_owned(), p))
        .collect();
    for gp in golden.properties() {
        let pname = gp.name();
        let Some(cp) = cur_props.get(pname.as_str()) else {
            errors.push(format!("removed property {pname}"));
            continue;
        };
        if gp.ty() != cp.ty() {
            errors.push(format!(
                "property {pname} type changed: {} -> {}",
                gp.ty(),
                cp.ty()
            ));
        }
        if (gp.access().read() && !cp.access().read())
            || (gp.access().write() && !cp.access().write())
        {
            errors.push(format!("property {pname} access narrowed"));
        }
    }

    let cur_sigs: BTreeMap<_, _> = current
        .signals()
        .map(|s| (s.name().as_str().to_owned(), s))
        .collect();
    for gs in golden.signals() {
        let sname = gs.name();
        let Some(cs) = cur_sigs.get(sname.as_str()) else {
            errors.push(format!("removed signal {sname}"));
            continue;
        };
        let g_args: Vec<_> = gs.args().iter().map(|a| a.ty().to_string()).collect();
        let c_args: Vec<_> = cs.args().iter().map(|a| a.ty().to_string()).collect();
        if g_args != c_args {
            errors.push(format!(
                "signal {sname} signature changed: {g_args:?} -> {c_args:?}"
            ));
        }
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

#[test]
fn introspection_xml_goldens_match_live_interfaces() {
    let tbus = TestBus::session_like().expect("test bus");
    let ex = ouro_test::exec();
    let cfg = IpcConfig::default();

    let svc_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("svc bus");
    let cli_bus = Bus::connect(ex, BusKind::Address(tbus.address.clone()), &cfg).expect("cli bus");

    let _app_primary = single_instance(&svc_bus, "Slice3XmlApp", &[OsString::from("xml")], |_| {
        CommandReply {
            exit: 0,
            stdout: String::new(),
            stderr: String::new(),
        }
    })
    .expect("app primary");
    let _debug_served = svc_bus
        .serve_debug(Debug1::new(
            DebugHooks::in_memory("info"),
            *cfg.max_arg_bytes(),
        ))
        .expect("serve debug");

    let introspect = |path: &str| -> String {
        let target = Target {
            dest: "tech.moins.Ouro.Slice3XmlApp",
            path,
            iface: "org.freedesktop.DBus.Introspectable",
            what: "introspect",
        };
        cli_bus
            .call(&target, "Introspect", &(), CallOpts::DEFAULT)
            .expect("Introspect")
    };

    let app_live_xml = introspect(APP1_PATH);
    let debug_live_xml = introspect(DEBUG1_PATH);

    let cases = [
        ("interfaces/Meta1.xml", META1_IFACE, app_live_xml.as_str()),
        ("interfaces/App1.xml", APP1_IFACE, app_live_xml.as_str()),
        (
            "interfaces/Debug1.xml",
            DEBUG1_IFACE,
            debug_live_xml.as_str(),
        ),
    ];

    for (golden_path, iface_name, live_xml) in cases {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(golden_path);
        let golden_xml = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("missing golden {golden_path}: {e}"));
        let golden_iface = parse_interface(&golden_xml, iface_name);
        let live_iface = parse_interface(live_xml, iface_name);
        check_compat(&golden_iface, &live_iface).unwrap_or_else(|errs| {
            panic!("golden mismatch for {iface_name}: {errs:?}\nlive:\n{live_xml}");
        });
        check_compat(&live_iface, &golden_iface).unwrap_or_else(|errs| {
            panic!("live interface has undocumented members not in {golden_path}: {errs:?}");
        });
    }

    let _unused_name_mode = NameMode::Unique;
}

#[test]
fn compat_checker_rejects_breaking_changes_and_accepts_additive_minor() {
    let base_xml = r#"<node>
      <interface name="tech.moins.Ouro.App1">
        <method name="CommandLine">
          <arg name="argv" type="aay" direction="in"/>
          <arg name="cwd" type="ay" direction="in"/>
          <arg name="options" type="a{sv}" direction="in"/>
          <arg name="exit" type="i" direction="out"/>
          <arg name="stdout" type="s" direction="out"/>
          <arg name="stderr" type="s" direction="out"/>
        </method>
        <method name="Quit"/>
        <property name="Version" type="s" access="read"/>
      </interface>
    </node>"#;

    let removed_method = r#"<node>
      <interface name="tech.moins.Ouro.App1">
        <method name="CommandLine">
          <arg name="argv" type="aay" direction="in"/>
          <arg name="cwd" type="ay" direction="in"/>
          <arg name="options" type="a{sv}" direction="in"/>
          <arg name="exit" type="i" direction="out"/>
          <arg name="stdout" type="s" direction="out"/>
          <arg name="stderr" type="s" direction="out"/>
        </method>
        <property name="Version" type="s" access="read"/>
      </interface>
    </node>"#;

    let changed_sig = r#"<node>
      <interface name="tech.moins.Ouro.App1">
        <method name="CommandLine">
          <arg name="argv" type="as" direction="in"/>
          <arg name="cwd" type="ay" direction="in"/>
          <arg name="options" type="a{sv}" direction="in"/>
          <arg name="exit" type="i" direction="out"/>
          <arg name="stdout" type="s" direction="out"/>
          <arg name="stderr" type="s" direction="out"/>
        </method>
        <method name="Quit"/>
        <property name="Version" type="s" access="read"/>
      </interface>
    </node>"#;

    let changed_prop = r#"<node>
      <interface name="tech.moins.Ouro.App1">
        <method name="CommandLine">
          <arg name="argv" type="aay" direction="in"/>
          <arg name="cwd" type="ay" direction="in"/>
          <arg name="options" type="a{sv}" direction="in"/>
          <arg name="exit" type="i" direction="out"/>
          <arg name="stdout" type="s" direction="out"/>
          <arg name="stderr" type="s" direction="out"/>
        </method>
        <method name="Quit"/>
        <property name="Version" type="u" access="read"/>
      </interface>
    </node>"#;

    let additive_minor = r#"<node>
      <interface name="tech.moins.Ouro.App1">
        <method name="CommandLine">
          <arg name="argv" type="aay" direction="in"/>
          <arg name="cwd" type="ay" direction="in"/>
          <arg name="options" type="a{sv}" direction="in"/>
          <arg name="exit" type="i" direction="out"/>
          <arg name="stdout" type="s" direction="out"/>
          <arg name="stderr" type="s" direction="out"/>
        </method>
        <method name="Quit"/>
        <method name="Activate"/>
        <property name="Version" type="s" access="read"/>
      </interface>
    </node>"#;

    let base = parse_interface(base_xml, APP1_IFACE);
    assert!(check_compat(&base, &parse_interface(removed_method, APP1_IFACE)).is_err());
    assert!(check_compat(&base, &parse_interface(changed_sig, APP1_IFACE)).is_err());
    assert!(check_compat(&base, &parse_interface(changed_prop, APP1_IFACE)).is_err());
    assert!(check_compat(&base, &parse_interface(additive_minor, APP1_IFACE)).is_ok());
}
