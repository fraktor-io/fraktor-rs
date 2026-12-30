# crates/actor

Classic `no_std` actor runtime kernel, port traits, pure domain logic, host adaptors (`std`, Tokio, WebAssembly, Embassy), and runtime bundle.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-actor-domain` | Pure no_std domain models and decision logic for the fraktor-rs actor kernel |
| [`port`](port/Cargo.toml) | `fraktor-actor-port` | no_std port traits defining the environment boundary for the fraktor-rs actor kernel |
| [`kernel`](kernel/Cargo.toml) | `fraktor-actor-kernel` | no_std actor execution kernel for fraktor-rs |
| [`adaptor-std`](adaptor-std/Cargo.toml) | `fraktor-actor-adaptor-std` | Standard library execution host and port adaptors for fraktor-rs actors |
| [`adaptor-tokio`](adaptor-tokio/Cargo.toml) | `fraktor-actor-adaptor-tokio` | Tokio runtime execution host and port adaptors for fraktor-rs actors |
| [`adaptor-wasm`](adaptor-wasm/Cargo.toml) | `fraktor-actor-adaptor-wasm` | Single-threaded browser WebAssembly host adapter for fraktor-rs actors |
| [`adaptor-embassy`](adaptor-embassy/Cargo.toml) | `fraktor-actor-adaptor-embassy` | no_std Embassy runtime host adapter for fraktor-rs actors |
| [`bundle`](bundle/Cargo.toml) | `fraktor-actor` | Actor runtime bundle for fraktor-rs with optional std and Tokio adaptors |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/guides/](https://docs.fraktor.io/user/guides/)
- Runnable examples: [examples/examples/actor/](../../examples/examples/actor/) (see [examples/README.md](../../examples/README.md))
- Repository root: [README.md](../../README.md)
