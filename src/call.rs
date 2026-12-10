//! Per-call timeout and flag options ([`CallOpts`], [`CallTimeout`]).

use std::time::Duration;

use zbus::proxy::MethodFlags;

use crate::IpcConfig;

/// Per-call timeout selector.
///
/// Named `CallTimeout` rather than `Deadline` to avoid clashing with `ouro_runtime::Deadline`.
///
/// ```
/// use ouro_ipc::{CallOpts, CallTimeout, IpcConfig};
/// use std::time::Duration;
///
/// let cfg = IpcConfig::default();
/// let opts = CallOpts::DEFAULT.with_timeout(CallTimeout::Ms(500));
/// assert_eq!(opts.resolve_timeout(&cfg), Duration::from_millis(500));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallTimeout {
    /// Use `ipc.method_timeout_ms`.
    Method,
    /// Use `ipc.interactive_timeout_ms` (for polkit prompts).
    Interactive,
    /// Explicit timeout in milliseconds.
    Ms(u32),
}

/// Per-call options passed to synchronous [`crate::Bus`] operations.
///
/// Every outgoing message unconditionally sets `NO_AUTO_START` (R7); `CallOpts` can only
/// additionally opt into `ALLOW_INTERACTIVE_AUTH` via [`CallOpts::interactive`].
///
/// ```
/// use ouro_ipc::{CallOpts, CallTimeout, IpcConfig};
/// use std::time::Duration;
/// use zbus::proxy::MethodFlags;
///
/// let cfg = IpcConfig::default();
/// assert!(CallOpts::DEFAULT.method_flags().contains(MethodFlags::NO_AUTO_START));
/// assert!(!CallOpts::DEFAULT.interactive_auth);
///
/// let interactive = CallOpts::interactive();
/// assert!(interactive.interactive_auth);
/// assert_eq!(interactive.resolve_timeout(&cfg), Duration::from_secs(300));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallOpts {
    /// Call deadline selection.
    pub timeout: CallTimeout,
    /// Whether to set D-Bus header flag `ALLOW_INTERACTIVE_AUTH` (0x4).
    pub interactive_auth: bool,
}

impl CallOpts {
    /// Default options: `CallTimeout::Method`, no interactive auth (`NO_AUTO_START` only).
    pub const DEFAULT: Self = Self {
        timeout: CallTimeout::Method,
        interactive_auth: false,
    };

    /// Interactive-authorisation options: `CallTimeout::Interactive` + `ALLOW_INTERACTIVE_AUTH`.
    #[must_use]
    pub const fn interactive() -> Self {
        Self {
            timeout: CallTimeout::Interactive,
            interactive_auth: true,
        }
    }

    /// Return a copy of `self` with an overridden [`CallTimeout`].
    #[must_use]
    pub const fn with_timeout(mut self, timeout: CallTimeout) -> Self {
        self.timeout = timeout;
        self
    }

    /// Compute the D-Bus [`MethodFlags`] for this call (`NO_AUTO_START` is always set).
    #[must_use]
    pub fn method_flags(&self) -> MethodFlags {
        if self.interactive_auth {
            MethodFlags::NO_AUTO_START | MethodFlags::ALLOW_INTERACTIVE_AUTH
        } else {
            MethodFlags::NO_AUTO_START
        }
    }

    /// Resolve the effective [`Duration`] against `cfg`.
    #[must_use]
    pub fn resolve_timeout(&self, cfg: &IpcConfig) -> Duration {
        let ms = match self.timeout {
            CallTimeout::Method => *cfg.method_timeout_ms(),
            CallTimeout::Interactive => *cfg.interactive_timeout_ms(),
            CallTimeout::Ms(ms) => ms,
        };
        Duration::from_millis(u64::from(ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_sets_only_no_auto_start() {
        let flags = CallOpts::DEFAULT.method_flags();
        assert!(flags.contains(MethodFlags::NO_AUTO_START));
        assert!(!flags.contains(MethodFlags::ALLOW_INTERACTIVE_AUTH));
    }

    #[test]
    fn interactive_sets_no_auto_start_and_allow_interactive_auth() {
        let flags = CallOpts::interactive().method_flags();
        assert!(flags.contains(MethodFlags::NO_AUTO_START));
        assert!(flags.contains(MethodFlags::ALLOW_INTERACTIVE_AUTH));
    }

    #[test]
    fn timeout_resolution_matches_config() {
        let cfg = IpcConfig::default();
        assert_eq!(
            CallOpts::DEFAULT.resolve_timeout(&cfg),
            Duration::from_millis(3_000)
        );
        assert_eq!(
            CallOpts::interactive().resolve_timeout(&cfg),
            Duration::from_millis(300_000)
        );
        assert_eq!(
            CallOpts::DEFAULT
                .with_timeout(CallTimeout::Ms(420))
                .resolve_timeout(&cfg),
            Duration::from_millis(420)
        );
    }
}
