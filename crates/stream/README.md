# crates/stream

Reactive stream execution kernel (`no_std`), sans-IO ports, pure domain logic, `std`/Tokio I/O adaptors, deflate/zstd codecs, and runtime bundle.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-stream-domain` | Pure no_std domain models and decision logic for the fraktor-rs stream kernel |
| [`port`](port/Cargo.toml) | `fraktor-stream-port` | no_std sans-IO port traits for the fraktor-rs stream kernel |
| [`kernel`](kernel/Cargo.toml) | `fraktor-stream-kernel` | no_std reactive stream execution kernel for fraktor-rs |
| [`adaptor-std`](adaptor-std/Cargo.toml) | `fraktor-stream-adaptor-std` | Standard library IO port adaptors for fraktor-rs streams |
| [`adaptor-tokio`](adaptor-tokio/Cargo.toml) | `fraktor-stream-adaptor-tokio` | Tokio IO port adaptors for fraktor-rs streams |
| [`adaptor-deflate`](adaptor-deflate/Cargo.toml) | `fraktor-stream-adaptor-deflate` | Pure-Rust deflate and gzip codec adaptor for fraktor-rs streams |
| [`adaptor-zstd`](adaptor-zstd/Cargo.toml) | `fraktor-stream-adaptor-zstd` | Zstandard (zstd) codec adaptor for fraktor-rs streams |
| [`bundle`](bundle/Cargo.toml) | `fraktor-stream` | Reactive stream bundle for fraktor-rs wiring std and codec adaptors into the stream kernel |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/guides/](https://docs.fraktor.io/user/guides/)
- Runnable examples: [examples/examples/stream/classic/](../../examples/examples/stream/classic/) (see [examples/README.md](../../examples/README.md))
- Design plan: [docs/design/stream-port-plan.md](../../docs/design/stream-port-plan.md)
- Repository root: [README.md](../../README.md)
