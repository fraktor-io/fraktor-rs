# crates/edge

`no_std` sans-IO edge client bridge and Tokio TCP/TLS/WebSocket gateway proxy representing edge devices as actors.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-edge-domain` | Pure no_std zero-alloc domain models and decision logic for fraktor-edge |
| [`port`](port/Cargo.toml) | `fraktor-edge-port` | no_std sans-IO port traits and wire envelope types for fraktor-edge |
| [`kernel`](kernel/Cargo.toml) | `fraktor-edge-kernel` | no_std sans-IO client bridge and gateway proxy kernel for fraktor-edge |
| [`adaptor-tokio`](adaptor-tokio/Cargo.toml) | `fraktor-edge-adaptor-tokio` | Tokio TCP, TLS, and WebSocket gateway that stands for an edge device as an actor |
| [`bundle`](bundle/Cargo.toml) | `fraktor-edge` | no_std edge actor bundle wiring client bridge and gateway proxy entry points |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/common/overview/](https://docs.fraktor.io/common/overview/)
- Runnable examples: [examples/examples/edge/](../../examples/examples/edge/) (see [examples/README.md](../../examples/README.md))
- Repository root: [README.md](../../README.md)
