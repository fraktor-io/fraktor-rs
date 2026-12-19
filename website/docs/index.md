# fraktor-rs Documentation

English | [日本語](index.ja.md)

`fraktor-rs` is a clean-room Rust port of Apache Pekko v2.0.0. Explore classic and typed actors, reactive streams, Artery remoting, and persistence contracts.

## Common documentation

Start here for project-wide concepts, crate structure, and compatibility policies:

- [Overview](common/overview.md) — Core goals (`no_std`-first, Apache Pekko v2.0.0 compatibility, Quint + MBT + Lean 4 verification) and the workspace crate map.
- [Architecture](common/architecture.md) — Layered crate design (`*-port`, `*-domain`, `*-kernel`, `*-adaptor-*`, public facades), dependency direction, and `no_std` boundaries.
- [Pekko Differences](common/pekko-differences.md) — Compatibility policy, intentional Rust and `no_std` adaptations, and how differences are tracked.
- [Glossary](common/glossary.md) — Core actor, stream, remote, and persistence terminology.

## User documentation

- [Getting started](user/getting-started.md) — Add dependencies and run your first typed actor program.
- [Guides](user/guides.md) — Task-oriented guides for adaptors, request-response messaging, supervision, timers, stashing, testing, streams, and `no_std`.
- [Using fraktor securely](user/security.md) — Remote transport defaults, the `TlsEnginePort` boundary, fuzzed parsers, size limits, and vulnerability reporting.
- [Concepts](user/concepts.md) — Typed actors, supervision hierarchies, Port & Adaptor boundaries, reactive streams, and verification.
- [Examples](user/examples.md) — Catalog of runnable examples and integration tests in `fraktor-examples`.
- [API reference](user/api-reference.md) — Workspace crate map, import conventions, and rustdoc generation.

## Developer documentation

- [Contributing to fraktor-rs](dev/contributing.md)
- [Development setup](dev/development-setup.md)
- [Testing and verification](dev/testing-and-verification.md)
- [Documentation policy](dev/documentation-policy.md)

## Repository

Browse the source code, issue tracker, and release history on [GitHub](https://github.com/fraktor-io/fraktor-rs).
