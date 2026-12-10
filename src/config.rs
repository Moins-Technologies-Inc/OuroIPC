//! Typed `[ipc]` and `[app]` configuration sections declared via `ouro_config::section!` (R6).

ouro_config::section! {
    /// D-Bus client and service configuration (`[ipc]`).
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
    /// Override `method_timeout_ms`.
    pub fn set_method_timeout_ms(&mut self, ms: u32) {
        self.method_timeout_ms = ms;
    }

    /// Override `connect_timeout_ms`.
    pub fn set_connect_timeout_ms(&mut self, ms: u32) {
        self.connect_timeout_ms = ms;
    }

    /// Override `interactive_timeout_ms`.
    pub fn set_interactive_timeout_ms(&mut self, ms: u32) {
        self.interactive_timeout_ms = ms;
    }

    /// Override `reconnect_backoff_ms`.
    pub fn set_reconnect_backoff_ms(&mut self, schedule: Vec<u32>) {
        self.reconnect_backoff_ms = schedule;
    }

    /// Override `read_retries`.
    pub fn set_read_retries(&mut self, retries: u8) {
        self.read_retries = retries;
    }
}

ouro_config::section! {
    /// Application single-instance configuration (`[app]`).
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
}
