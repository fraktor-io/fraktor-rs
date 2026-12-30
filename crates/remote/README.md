# crates/remote

Sans-IO Artery remoting kernel, port traits, pure domain models, `std`/Tokio transport adaptors, and runtime bundle.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-remote-domain` | Pure no_std domain models and decision logic for the fraktor-rs Artery remote kernel |
| [`port`](port/Cargo.toml) | `fraktor-remote-port` | no_std sans-IO port traits for the fraktor-rs Artery remote kernel |
| [`kernel`](kernel/Cargo.toml) | `fraktor-remote-kernel` | Sans-IO Artery remoting kernel for fraktor-rs |
| [`adaptor-std`](adaptor-std/Cargo.toml) | `fraktor-remote-adaptor-std` | Standard library TCP, timer, clock, and flight recorder adaptors for fraktor-rs remote |
| [`adaptor-tokio`](adaptor-tokio/Cargo.toml) | `fraktor-remote-adaptor-tokio` | Tokio async TCP, timer, and clock adaptors for fraktor-rs remote |
| [`bundle`](bundle/Cargo.toml) | `fraktor-remote` | Remote transport bundle for fraktor-rs wiring std and Tokio adaptors into the remote kernel |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/security/](https://docs.fraktor.io/user/security/)
- Runnable examples: [examples/examples/remote/](../../examples/examples/remote/) (see [examples/README.md](../../examples/README.md))
- Design plan: [docs/design/remote-port-plan.md](../../docs/design/remote-port-plan.md)
- Repository root: [README.md](../../README.md)
