//! Introspection XML golden & `zbus_xml` backward-compatibility tests for
//! `Meta1`, `App1`, `Debug1`, `Module1`, and `ModuleHost1` (CORE-007 acceptance 10).

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use ouro_ipc::module::{
    HelloReply, HelloRequest, InvokeReply, MODULE_HOST1_IFACE, MODULE_HOST1_PATH, MODULE1_IFACE,
    MODULE1_PATH, Module1, ModuleClient, ModuleHandler, ModuleHost1, ModuleHostHandler,
    P2pModuleEndpoint, ViewNode,
};
use ouro_ipc::{
    APP1_IFACE, APP1_PATH, Bus, BusKind, CallOpts, CommandReply, DEBUG1_IFACE, DEBUG1_PATH, Debug1,
    DebugHooks, IpcConfig, META1_IFACE, NameMode, Target, single_instance,
};
use ouro_test::dbus::{TestBus, p2p_pair};
use zbus::OwnedVariant;
use zbus_xml::{ArgDirection, Interface, Node};

struct XmlDummyModule;

impl ModuleHandler for XmlDummyModule {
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

struct XmlDummyHost;

impl ModuleHostHandler for XmlDummyHost {
    fn open_page(&self, _page: String) -> zbus::fdo::Result<()> {
        Ok(())
    }

    fn request_attention(&self) -> zbus::fdo::Result<()> {
        Ok(())
    }

    fn host_info(&self) -> zbus::fdo::Result<HashMap<String, OwnedVariant>> {
        Ok(HashMap::new())
    }
}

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

    // Introspect live Module1 and ModuleHost1 over p2p_pair.
    let (server_conn, client_conn) = p2p_pair(ex).expect("p2p pair");
    let host_iface = ModuleHost1::new(
        ex,
        "xml-mod",
        NonZeroUsize::new(2).expect("non-zero"),
        *cfg.max_arg_bytes(),
        XmlDummyHost,
    );
    let host_cli =
        ModuleClient::from_p2p_connection(ex, "xml-mod", server_conn, &cfg, Some(host_iface))
            .expect("host p2p");
    let mod_ep = P2pModuleEndpoint::from_connection(
        ex,
        client_conn,
        Module1::new(ex, *cfg.max_arg_bytes(), XmlDummyModule),
        &cfg,
    )
    .expect("module p2p");

    let host_conn = host_cli.connection().expect("p2p conn").clone();
    let module1_live_xml: String = ex
        .run(
            async move {
                let msg = host_conn
                    .call_method(
                        None::<&str>,
                        MODULE1_PATH,
                        Some("org.freedesktop.DBus.Introspectable"),
                        "Introspect",
                        &(),
                    )
                    .await
                    .expect("introspect Module1");
                msg.body().deserialize::<String>().expect("string body")
            },
            Duration::from_secs(2),
        )
        .expect("run introspect Module1");

    let mod_conn = mod_ep.connection().clone();
    let module_host1_live_xml: String = ex
        .run(
            async move {
                let msg = mod_conn
                    .call_method(
                        None::<&str>,
                        MODULE_HOST1_PATH,
                        Some("org.freedesktop.DBus.Introspectable"),
                        "Introspect",
                        &(),
                    )
                    .await
                    .expect("introspect ModuleHost1");
                msg.body().deserialize::<String>().expect("string body")
            },
            Duration::from_secs(2),
        )
        .expect("run introspect ModuleHost1");

    let cases = [
        ("interfaces/Meta1.xml", META1_IFACE, app_live_xml.as_str()),
        ("interfaces/App1.xml", APP1_IFACE, app_live_xml.as_str()),
        (
            "interfaces/Debug1.xml",
            DEBUG1_IFACE,
            debug_live_xml.as_str(),
        ),
        (
            "interfaces/Module1.xml",
            MODULE1_IFACE,
            module1_live_xml.as_str(),
        ),
        (
            "interfaces/ModuleHost1.xml",
            MODULE_HOST1_IFACE,
            module_host1_live_xml.as_str(),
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

    // Also verify signal removal & signature change rejection on Module1.
    let mod1_base = parse_interface(
        r#"<node>
          <interface name="tech.moins.Ouro.Module1">
            <method name="Stop"/>
            <signal name="ViewChanged"><arg name="seq" type="t"/></signal>
            <signal name="Notice"><arg name="level" type="u"/><arg name="text" type="s"/></signal>
          </interface>
        </node>"#,
        MODULE1_IFACE,
    );
    let mod1_removed_sig = parse_interface(
        r#"<node>
          <interface name="tech.moins.Ouro.Module1">
            <method name="Stop"/>
            <signal name="ViewChanged"><arg name="seq" type="t"/></signal>
          </interface>
        </node>"#,
        MODULE1_IFACE,
    );
    let mod1_changed_sig = parse_interface(
        r#"<node>
          <interface name="tech.moins.Ouro.Module1">
            <method name="Stop"/>
            <signal name="ViewChanged"><arg name="seq" type="u"/></signal>
            <signal name="Notice"><arg name="level" type="u"/><arg name="text" type="s"/></signal>
          </interface>
        </node>"#,
        MODULE1_IFACE,
    );
    assert!(check_compat(&mod1_base, &mod1_removed_sig).is_err());
    assert!(check_compat(&mod1_base, &mod1_changed_sig).is_err());
}
