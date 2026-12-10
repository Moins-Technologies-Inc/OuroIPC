//! Declarative [`sync_client!`] macro for typed synchronous D-Bus clients (CORE-007).

/// Declare a typed synchronous D-Bus client backed by [`crate::Bus`].
///
/// All methods carry `NO_AUTO_START` (R7), wrap calls in `ouro_runtime::perf_span!("ipc.call")`,
/// and read/write properties directly via [`crate::Bus::get_prop`] / [`crate::Bus::set_prop`]
/// without property caching.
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
            let _span = $crate::__private::perf_span!(
                "ipc.call",
                what = Self::TARGET.what,
                member = $dbus_name
            )
            .entered();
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
            let _span = $crate::__private::perf_span!(
                "ipc.call",
                what = Self::TARGET.what,
                member = $dbus_name
            )
            .entered();
            self.bus.get_prop(&Self::TARGET, $dbus_name)
        }
        #[doc = ::core::concat!("Write D-Bus property `", $dbus_name, "`.")]
        pub fn $set_fn(
            &self,
            value: $ty,
            opts: $crate::CallOpts,
        ) -> ::core::result::Result<(), $crate::IpcError> {
            let _span = $crate::__private::perf_span!(
                "ipc.call",
                what = Self::TARGET.what,
                member = $dbus_name
            )
            .entered();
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
            let _span = $crate::__private::perf_span!(
                "ipc.call",
                what = Self::TARGET.what,
                member = $dbus_name
            )
            .entered();
            self.bus.call(&Self::TARGET, $dbus_name, &($($arg,)*), opts)
        }
        $crate::sync_client!(@items $($rest)*);
    };

    // Method with implicit D-Bus member name
    (@items
        $(#[$m:meta])*
        fn $fn_name:ident ( $($arg:ident : $arg_ty:ty),* $(,)? ) -> $ret:ty;
        $($rest:tt)*
    ) => {
        #[doc = ::core::concat!("Call D-Bus method `", ::core::stringify!($fn_name), "`.")]
        $(#[$m])*
        pub fn $fn_name(
            &self,
            $($arg: $arg_ty,)*
            opts: $crate::CallOpts,
        ) -> ::core::result::Result<$ret, $crate::IpcError> {
            let _span = $crate::__private::perf_span!(
                "ipc.call",
                what = Self::TARGET.what,
                member = ::core::stringify!($fn_name)
            )
            .entered();
            self.bus.call(
                &Self::TARGET,
                ::core::stringify!($fn_name),
                &($($arg,)*),
                opts,
            )
        }
        $crate::sync_client!(@items $($rest)*);
    };
}
