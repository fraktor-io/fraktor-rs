# crates/actor-typed

Typed actor layer (`Behavior<T>`, `Behaviors`, `ActorRef<T>`) providing compile-time message protocols on top of the classic actor kernel.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-actor-typed-domain` | Pure no_std domain models and decision logic for fraktor-rs typed actors |
| [`kernel`](kernel/Cargo.toml) | `fraktor-actor-typed-kernel` | Typed actor layer for fraktor-rs with compile-time message protocols |
| [`bundle`](bundle/Cargo.toml) | `fraktor-actor-typed` | Typed actor bundle for fraktor-rs that starts typed actor systems on std and Tokio |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/user/getting-started/](https://docs.fraktor.io/user/getting-started/)
- Runnable examples: [examples/examples/actor/typed/](../../examples/examples/actor/typed/) (see [examples/README.md](../../examples/README.md))
- Design plan: [docs/design/actor-typed-plan.md](../../docs/design/actor-typed-plan.md)
- Repository root: [README.md](../../README.md)
