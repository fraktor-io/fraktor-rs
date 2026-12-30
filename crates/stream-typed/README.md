# crates/stream-typed

Typed stream materializer and typed actor interoperability built on top of `crates/stream`.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`kernel`](kernel/Cargo.toml) | `fraktor-stream-typed-kernel` | no_std typed stream materializer and actor interop for fraktor-rs |
| [`bundle`](bundle/Cargo.toml) | `fraktor-stream-typed` | Typed stream bundle for fraktor-rs wiring the stream bundle into the typed stream materializer |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/guides/](https://docs.fraktor.io/user/guides/)
- Runnable examples: [examples/examples/stream/typed/](../../examples/examples/stream/typed/) (see [examples/README.md](../../examples/README.md))
- Design plan: [docs/design/stream-port-plan.md](../../docs/design/stream-port-plan.md)
- Repository root: [README.md](../../README.md)
