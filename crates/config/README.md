# crates/config

Sans-IO `no_std` HOCON and JSON configuration kernel, port traits, pure domain judgments, and `std` file/environment adaptor.

## Crates

| Role | Crate | Description |
| :--- | :--- | :--- |
| [`domain`](domain/Cargo.toml) | `fraktor-config-domain` | Pure no_std, zero-alloc value objects and judgments for fraktor-rs HOCON configuration |
| [`port`](port/Cargo.toml) | `fraktor-config-port` | no_std (alloc) sans-IO port traits of the fraktor-rs HOCON configuration |
| [`kernel`](kernel/Cargo.toml) | `fraktor-config-kernel` | Sans-IO no_std (alloc) HOCON and JSON configuration kernel for fraktor-rs |
| [`adaptor-std`](adaptor-std/Cargo.toml) | `fraktor-config-adaptor-std` | Standard library file and environment access of the fraktor-rs HOCON configuration |

## Links

- Documentation: [Overview](https://docs.fraktor.io/common/overview/) · [Architecture](https://docs.fraktor.io/common/architecture/) · [Crate status matrix](https://docs.fraktor.io/common/crate-status-matrix/) · [API reference](https://docs.fraktor.io/user/api-reference/)
- Guides: [https://docs.fraktor.io/common/overview/](https://docs.fraktor.io/common/overview/)
- Runnable examples: [examples/README.md](../../examples/README.md)
- Design plan: [docs/design/config-hocon-architecture.md](../../docs/design/config-hocon-architecture.md)
- Repository root: [README.md](../../README.md)
