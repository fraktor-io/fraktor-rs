# crates/coordination

Lease-based coordination primitives ensuring at most one owner holds a named resource at a time.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-coordination-domain` | Pure no_std decision logic for fraktor-rs leases |
| [`bundle`](bundle/Cargo.toml) | `fraktor-coordination` | Leases for fraktor-rs: one owner at a time for a named resource |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/common/overview/](https://docs.fraktor.io/common/overview/)
- Runnable examples: [examples/examples/coordination/](../../examples/examples/coordination/) (see [examples/README.md](../../examples/README.md))
- Repository root: [README.md](../../README.md)
