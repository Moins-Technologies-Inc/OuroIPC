//! Declarative [`sync_client!`] macro for typed synchronous D-Bus clients (CORE-007).

/// Declare a typed synchronous D-Bus client backed by [`crate::Bus`].
///
/// The bus selector after `on` must be `System` or `Session`. Every method and property requires
/// an explicit D-Bus member name literal, carries `NO_AUTO_START` (R7), emits a single
/// `ouro_runtime::perf_span!("ipc.call")` via [`crate::Bus`], and reads/writes properties directly
/// via [`crate::Bus::get_prop`] / [`crate::Bus::set_prop`] without property caching.
///
/// ```
/// ouro_ipc::sync_client! {
///     /// Session bus example client.
///     pub struct DemoSessionClient on Session,
///         dest = "tech.moins.Test.Demo",
///         path = "/tech/moins/Test/Demo",
///         iface = "tech.moins.Test.Demo1",
///         what = "demo";
///     prop version = "Version": u32 [ro];
///     prop enabled = "Enabled": bool [rw, set_enabled];
///     fn ping = "Ping"() -> ();
///     fn add = "Add"(a: u32, b: u32) -> u32;
/// }
///
/// ouro_ipc::sync_client! {
///     /// System bus example client.
///     pub struct DemoSystemClient on System,
///         dest = "org.freedesktop.DBus",
///         path = "/org/freedesktop/DBus",
///         iface = "org.freedesktop.DBus",
///         what = "dbus";
///     fn get_id = "GetId"() -> String;
/// }
///
/// assert_eq!(DemoSessionClient::TARGET.dest, "tech.moins.Test.Demo");
/// assert!(DemoSessionClient::TARGET.validate().is_ok());
/// assert_eq!(DemoSystemClient::TARGET.what, "dbus");
/// ```
///
/// Invalid bus selectors (anything other than `System` or `Session`) are rejected at compile time:
///
/// ```compile_fail
/// ouro_ipc::sync_client! {
///     pub struct BadBus on Banana,
///         dest = "org.example.Svc",
///         path = "/org/example/Svc",
///         iface = "org.example.Svc1",
///         what = "bad";
///     fn ping = "Ping"() -> ();
/// }
/// ```
///
/// Omitting the explicit D-Bus member name literal is rejected at compile time:
///
/// ```compile_fail
/// ouro_ipc::sync_client! {
///     pub struct ImplicitName on Session,
///         dest = "org.example.Svc",
///         path = "/org/example/Svc",
///         iface = "org.example.Svc1",
///         what = "bad";
///     fn ping() -> ();
/// }
/// ```
#[macro_export]
macro_rules! sync_client {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident on $bus_kind:ident,
        dest = $dest:expr,
        path = $path:expr,
        iface = $iface:expr,
        what = $what:expr;
        $($items:tt)*
    ) => {
        $crate::sync_client!(@bus_kind $bus_kind);

        $(#[$meta])*
        #[derive(Clone)]
        $vis struct $name {
            bus: $crate::Bus,
        }

        impl $name {
            /// Static D-Bus target for this client.
            pub const TARGET: $crate::Target<'static> = $crate::Target {
                dest: $dest,
                path: $path,
                iface: $iface,
                what: $what,
            };

            /// Wrap an existing [`crate::Bus`].
            #[must_use]
            pub const fn new(bus: $crate::Bus) -> Self {
                Self { bus }
            }

            /// Borrow the underlying [`crate::Bus`].
            #[must_use]
            pub const fn bus(&self) -> &$crate::Bus {
                &self.bus
            }

            $crate::sync_client!(@items $($items)*);
        }
    };

    (@bus_kind System) => {};
    (@bus_kind Session) => {};

    (@items) => {};

    // Read-only property with explicit D-Bus name
    (@items
        $(#[$m:meta])*
        prop $fn_name:ident = $dbus_name:literal : $ty:ty [ro];
        $($rest:tt)*
    ) => {
        #[doc = ::core::concat!("Read D-Bus property `", $dbus_name, "`.")]
        $(#[$m])*
        pub fn $fn_name(&self) -> ::core::result::Result<$ty, $crate::IpcError> {
            self.bus.get_prop(&Self::TARGET, $dbus_name)
        }
        $crate::sync_client!(@items $($rest)*);
    };

    // Read-write property with explicit D-Bus name and setter ident
    (@items
        $(#[$m:meta])*
        prop $fn_name:ident = $dbus_name:literal : $ty:ty [rw, $set_fn:ident];
        $($rest:tt)*
    ) => {
        #[doc = ::core::concat!("Read D-Bus property `", $dbus_name, "`.")]
        $(#[$m])*
        pub fn $fn_name(&self) -> ::core::result::Result<$ty, $crate::IpcError> {
            self.bus.get_prop(&Self::TARGET, $dbus_name)
        }
        #[doc = ::core::concat!("Write D-Bus property `", $dbus_name, "`.")]
        pub fn $set_fn(
            &self,
            value: $ty,
            opts: $crate::CallOpts,
        ) -> ::core::result::Result<(), $crate::IpcError> {
            self.bus.set_prop(&Self::TARGET, $dbus_name, value, opts)
        }
        $crate::sync_client!(@items $($rest)*);
    };

    // Method with explicit D-Bus member name
    (@items
        $(#[$m:meta])*
        fn $fn_name:ident = $dbus_name:literal ( $($arg:ident : $arg_ty:ty),* $(,)? ) -> $ret:ty;
        $($rest:tt)*
    ) => {
        #[doc = ::core::concat!("Call D-Bus method `", $dbus_name, "`.")]
        $(#[$m])*
        pub fn $fn_name(
            &self,
            $($arg: $arg_ty,)*
            opts: $crate::CallOpts,
        ) -> ::core::result::Result<$ret, $crate::IpcError> {
            self.bus.call(&Self::TARGET, $dbus_name, &($($arg,)*), opts)
        }
        $crate::sync_client!(@items $($rest)*);
    };
}
