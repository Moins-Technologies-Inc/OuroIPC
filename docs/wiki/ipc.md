# `ouro-ipc` (CORE-007) engineering notes

## Spike S1 (OuroIPC#2) verification results

Verified on the workstation (`x86_64-unknown-linux-gnu`, Rust `1.100.0`, `zbus 6.6.0` with
`default-features = false`, `features = ["tokio", "proxy", "service", "tracing", "p2p"]`):

- **Connection inside `Exec::async_spawn` (`current_thread` flavour)**: `Bus::connect` and
  `Bus::lazy` bind `zbus::Connection` to `ouro-runtime`'s Tokio executor. Polling
  `zbus::connection::Builder::build` on a plain thread outside `Exec` returns
  `zbus::Error::Unsupported` immediately (`tests/client_basic.rs`).
- **Concurrent serve + signals + sync callers**: `#[zbus::interface]` object server + signal
  emission run concurrently with 4 synchronous threads bridging via `Bus::call` (`Exec::run`)
  without deadlocks or starvation (`tests/client_basic.rs`).
- **`Bus::with` closure signature**: `FnOnce(zbus::Connection) -> Fut + Send + 'static` with
  `Fut: Future<Output = zbus::Result<R>> + Send + 'static` compiles and executes uncached
  (`CacheProperties::No`) proxies under `opts.timeout`.
- **Feature tree & thread census**:
  - `cargo tree -e features -i zbus`: `tokio`, `proxy`, `service`, `tracing`, `p2p`, `comms`,
    `core`, `core-p2p`, `zruntime` (no `default-rt`).
  - `cargo tree -e features -i zruntime`: `broadcast`, `event`, `lock`, `tracing`, `unblock`
    (no `runtime`/`helper`/`tcp`/`unix`/`process`).
  - `Exec::threads()` reports `ouro-async`; `/proc/self/task` contains zero `zruntime*` or
    `zbus*` threads; `TestBus::unique_names_of(pid)` confirms 1 connection per bus per process.
- **Bridge latency (`--release`, 100 000 calls on `TestBus`, workstation)**:
  - Direct `await` baseline (10 000 calls): `p50 = 80.70 us`, `p99 = 129.74 us`
  - Sequential sync `Bus::call` (100 000 calls): `p50 = 95.77 us`, `p99 = 190.63 us`
  - Bridge overhead (`seq_p50 - direct_p50`): **`15.07 us`** (budget `< 50 us`)
  - 8-thread concurrent sync `Bus::call` (100 000 calls): `p50 = 199.18 us`, `p99 = 520.43 us`
  - Laptop numbers: not yet measured (workstation-only run).
