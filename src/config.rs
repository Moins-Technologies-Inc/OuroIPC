//! Typed `[ipc]` and `[app]` configuration sections declared via `ouro_config::section!` (R6).

ouro_config::section! {
    /// D-Bus client and service configuration (`[ipc]`).
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// assert_eq!(*cfg.method_timeout_ms(), 3_000);
    /// cfg.set_method_timeout_ms(500);
    /// assert_eq!(*cfg.method_timeout_ms(), 500);
    /// ```
    pub struct IpcConfig in "ipc" (version = 1) {
        /// Default method call timeout in milliseconds (`CallTimeout::Method`).
        method_timeout_ms: u32 = 3_000, range = 100..=60_000, reload = hot;
        /// Timeout in milliseconds for connecting and authenticating to a bus.
        connect_timeout_ms: u32 = 2_000, range = 100..=60_000, reload = hot;
        /// Timeout in milliseconds for interactive-auth calls (`CallTimeout::Interactive`).
        interactive_timeout_ms: u32 = 300_000, range = 1_000..=600_000, reload = hot;
        /// Per-subscription coalescing queue capacity in distinct keys.
        subscription_queue: u32 = 256, range = 16..=65_536, reload = restart;
        /// Reconnect backoff schedule in milliseconds (attempted only while a call is in flight).
        reconnect_backoff_ms: Vec<u32> = vec![100, 500, 2_000], reload = hot;
        /// Automatic retries for idempotent reads after `Timeout`, `NoReply`, or reconnect (E15).
        read_retries: u8 = 1, range = 0..=5, reload = hot;
        /// Maximum byte length of any single string/array argument accepted by Ouro services.
        max_arg_bytes: u32 = 65_536, range = 1_024..=16_777_216, reload = restart;
        /// Export `tech.moins.Ouro.Debug1` on the session bus.
        debug_interface: bool = true, reload = restart;
    }
}

impl IpcConfig {
    /// Override `method_timeout_ms`, clamping to the declared range `100..=60_000`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_method_timeout_ms(50);
    /// assert_eq!(*cfg.method_timeout_ms(), 100);
    /// ```
    pub fn set_method_timeout_ms(&mut self, ms: u32) {
        self.method_timeout_ms = ms.clamp(100, 60_000);
    }

    /// Override `connect_timeout_ms`, clamping to the declared range `100..=60_000`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_connect_timeout_ms(1_500);
    /// assert_eq!(*cfg.connect_timeout_ms(), 1_500);
    /// ```
    pub fn set_connect_timeout_ms(&mut self, ms: u32) {
        self.connect_timeout_ms = ms.clamp(100, 60_000);
    }

    /// Override `interactive_timeout_ms`, clamping to the declared range `1_000..=600_000`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_interactive_timeout_ms(120_000);
    /// assert_eq!(*cfg.interactive_timeout_ms(), 120_000);
    /// ```
    pub fn set_interactive_timeout_ms(&mut self, ms: u32) {
        self.interactive_timeout_ms = ms.clamp(1_000, 600_000);
    }

    /// Override `subscription_queue`, clamping to the declared range `16..=65_536`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_subscription_queue(4);
    /// assert_eq!(*cfg.subscription_queue(), 16);
    /// ```
    pub fn set_subscription_queue(&mut self, capacity: u32) {
        self.subscription_queue = capacity.clamp(16, 65_536);
    }

    /// Override `reconnect_backoff_ms`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_reconnect_backoff_ms(vec![50, 200]);
    /// assert_eq!(cfg.reconnect_backoff_ms(), &[50, 200]);
    /// ```
    pub fn set_reconnect_backoff_ms(&mut self, schedule: Vec<u32>) {
        self.reconnect_backoff_ms = schedule;
    }

    /// Override `read_retries`, clamping to the declared range `0..=5`.
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_read_retries(10);
    /// assert_eq!(*cfg.read_retries(), 5);
    /// ```
    pub fn set_read_retries(&mut self, retries: u8) {
        self.read_retries = retries.min(5);
    }

    /// Override `debug_interface` (controls whether `tech.moins.Ouro.Debug1` may be exported).
    ///
    /// ```
    /// use ouro_ipc::IpcConfig;
    ///
    /// let mut cfg = IpcConfig::default();
    /// cfg.set_debug_interface(false);
    /// assert!(!*cfg.debug_interface());
    /// ```
    pub fn set_debug_interface(&mut self, enabled: bool) {
        self.debug_interface = enabled;
    }
}

ouro_config::section! {
    /// Application single-instance configuration (`[app]`).
    ///
    /// ```
    /// use ouro_ipc::AppIpcConfig;
    ///
    /// let cfg = AppIpcConfig::default();
    /// assert!(*cfg.single_instance());
    /// ```
    pub struct AppIpcConfig in "app" (version = 1) {
        /// Enforce single-instance forwarding over the session bus.
        single_instance: bool = true, reload = restart;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ouro_config::Section;

    #[test]
    fn ipc_config_defaults_and_keys() {
        let cfg = IpcConfig::default();
        assert_eq!(*cfg.method_timeout_ms(), 3_000);
        assert_eq!(*cfg.connect_timeout_ms(), 2_000);
        assert_eq!(*cfg.interactive_timeout_ms(), 300_000);
        assert_eq!(*cfg.subscription_queue(), 256);
        assert_eq!(cfg.reconnect_backoff_ms(), &[100, 500, 2_000]);
        assert_eq!(*cfg.read_retries(), 1);
        assert_eq!(*cfg.max_arg_bytes(), 65_536);
        assert!(*cfg.debug_interface());
        assert_eq!(IpcConfig::NAMESPACE, "ipc");
        assert_eq!(IpcConfig::keys().len(), 8);
    }

    #[test]
    fn app_ipc_config_defaults() {
        let cfg = AppIpcConfig::default();
        assert!(*cfg.single_instance());
        assert_eq!(AppIpcConfig::NAMESPACE, "app");
    }

    #[test]
    fn setters_clamp_to_declared_ranges() {
        let mut cfg = IpcConfig::default();

        cfg.set_method_timeout_ms(0);
        assert_eq!(*cfg.method_timeout_ms(), 100);
        cfg.set_method_timeout_ms(999_999);
        assert_eq!(*cfg.method_timeout_ms(), 60_000);
        cfg.set_method_timeout_ms(2_500);
        assert_eq!(*cfg.method_timeout_ms(), 2_500);

        cfg.set_connect_timeout_ms(1);
        assert_eq!(*cfg.connect_timeout_ms(), 100);
        cfg.set_connect_timeout_ms(999_999);
        assert_eq!(*cfg.connect_timeout_ms(), 60_000);

        cfg.set_interactive_timeout_ms(50);
        assert_eq!(*cfg.interactive_timeout_ms(), 1_000);
        cfg.set_interactive_timeout_ms(9_000_000);
        assert_eq!(*cfg.interactive_timeout_ms(), 600_000);

        cfg.set_read_retries(99);
        assert_eq!(*cfg.read_retries(), 5);
        cfg.set_read_retries(0);
        assert_eq!(*cfg.read_retries(), 0);

        let mut errs = Vec::new();
        cfg.validate(&mut errs);
        assert!(errs.is_empty(), "clamped config must validate: {errs:?}");
    }

    #[cfg(feature = "schema")]
    #[test]
    fn schema_json_includes_ipc_and_app_sections() {
        let registry = ouro_config::Registry::builder()
            .with::<IpcConfig>()
            .with::<AppIpcConfig>()
            .build()
            .expect("registry build");
        let schema = ouro_config::schema_json(&registry, None);
        let text = schema.to_string();
        assert!(text.contains("\"ipc\""), "schema missing ipc: {text}");
        assert!(text.contains("\"app\""), "schema missing app: {text}");
        assert!(
            text.contains("method_timeout_ms"),
            "schema missing method_timeout_ms: {text}"
        );
        assert!(
            text.contains("single_instance"),
            "schema missing single_instance: {text}"
        );
    }
}
