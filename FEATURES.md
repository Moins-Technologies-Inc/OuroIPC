# OuroIPC features

| ID | Feature | Plan | Status | Notes |
|---|---|---|---|---|
| CORE-007-S1 | Spike S1 (zbus half): `zbus 6` (`tokio`, no `default-rt`) on `Exec`, bridge latency | `CORE-007` rev 6.4 | Done | `OuroIPC#2`, PR `#8` |
| CORE-007-1 | Slice 1: `Bus` client facade, `CallOpts`, R7 `NO_AUTO_START`, R10, E15, `sync_client!` | `CORE-007` rev 6.4 | Done | `OuroIPC#3`, PR `#8` |
| CORE-007-2 | Slice 2: `Subscription` (`queue::Coalescing`, R11), `NameMode::Queued` (R14), `portal` | `CORE-007` rev 6.4 | Done | `OuroIPC#4`, PR `#9` |
| CORE-007-3 | Slice 3: Service helpers (`Meta1`, `Served`, `caller`), `App1`/`single_instance`, `Debug1`, R19 | `CORE-007` rev 6.4 | Done | `OuroIPC#5`, PR `#10` |
| CORE-007-4 | Slice 4: `Module1`/`ModuleHost1`, `spawn` p2p & `session-bus` transports, bounded `Exec::serial` R19, `View` codec | `CORE-007` rev 6.4 | Done | `OuroIPC#6` |
