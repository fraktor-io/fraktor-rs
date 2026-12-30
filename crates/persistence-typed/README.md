# crates/persistence-typed

Typed event sourcing with move-only state and events built on top of `crates/persistence` and `crates/actor-typed`.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-persistence-typed-domain` | Pure no_std value objects and decision logic of fraktor-rs typed persistence |
| [`kernel`](kernel/Cargo.toml) | `fraktor-persistence-typed-kernel` | Typed event sourcing for fraktor-rs actors with move-only state and events |
| [`bundle`](bundle/Cargo.toml) | `fraktor-persistence-typed` | Typed persistence bundle for fraktor-rs wiring storage plugins into event sourced behaviors |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/guides/](https://docs.fraktor.io/user/guides/)
- Runnable examples: [examples/examples/persistence/typed/](../../examples/examples/persistence/typed/) (see [examples/README.md](../../examples/README.md))
- Repository root: [README.md](../../README.md)
