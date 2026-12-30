# crates/persistence

Sans-IO persistence plugin SPI, classic event sourcing kernel, pure domain logic, `std`/Tokio adaptors, and runtime bundle.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-persistence-domain` | Pure no_std value objects and decision logic of the fraktor-rs classic persistence kernel and persistence queries |
| [`port`](port/Cargo.toml) | `fraktor-persistence-port` | no_std sans-IO plugin SPI traits and plugin registry contracts for fraktor-rs persistence |
| [`kernel`](kernel/Cargo.toml) | `fraktor-persistence-kernel` | Executor-independent polling of persistence operations for fraktor-rs |
| [`adaptor-std`](adaptor-std/Cargo.toml) | `fraktor-persistence-adaptor-std` | Standard-library synchronous persistence future driver, plugin registry, and crash-safe file-based persistence plugins for fraktor-rs |
| [`adaptor-tokio`](adaptor-tokio/Cargo.toml) | `fraktor-persistence-adaptor-tokio` | Tokio runtime context adapters for persistence journal and snapshot store plugins in fraktor-rs |
| [`bundle`](bundle/Cargo.toml) | `fraktor-persistence` | Persistence bundle for fraktor-rs wiring std and Tokio adaptors into the Persistence extension |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/guides/](https://docs.fraktor.io/user/guides/)
- Runnable examples: [examples/examples/persistence/](../../examples/examples/persistence/) (see [examples/README.md](../../examples/README.md))
- Repository root: [README.md](../../README.md)
