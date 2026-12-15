# fraktor-rs Documentation

English | [日本語](index.ja.md)

`fraktor-rs` is a clean-room Rust port of Apache Pekko v2.0.0. This site hosts the public bilingual documentation for `fraktor-rs`.

## Common documentation

Start here for project-wide concepts, crate structure, and compatibility policies:

- [Overview](common/overview.md) — Core goals (`no_std`-first, Apache Pekko v2.0.0 compatibility, Quint + MBT + Lean 4 verification) and the workspace crate map.
- [Architecture](common/architecture.md) — Layered crate design (`*-port`, `*-domain`, `*-kernel`, `*-adaptor-*`, public facades), dependency direction, and `no_std` boundaries.
- [Pekko Differences](common/pekko-differences.md) — Compatibility policy, intentional Rust and `no_std` adaptations, and how differences are tracked.
- [Glossary](common/glossary.md) — Core actor, stream, and remote terminology.

## Site status

This site hosts the Common documentation layer alongside bilingual English and Japanese routing and automated isolation and link verification. User and Developer documentation sections will be added in upcoming milestones.

## Repository

Browse the source code, issue tracker, and release history on [GitHub](https://github.com/fraktor-io/fraktor-rs).
