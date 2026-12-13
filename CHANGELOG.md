# Changelog

English | [日本語](CHANGELOG.ja.md)

## Unreleased

### Changed

- Split the actor kernel into the `fraktor-actor-kernel` crate (#931 S10-3, #950). Public paths under `fraktor_actor::kernel::...` and `fraktor_actor::adaptor::...` remain unchanged. The 9 ask-family types and their inherent methods moved to `fraktor-actor-kernel`, with legacy paths under `fraktor_actor::adaptor::...` referring to the same types.
- Changed formatted type names: kernel types and ask-family types now start with `fraktor_actor_kernel::kernel::...` (`type_name`, `payload_type_name`, dead-letter log lines, `pekkoMessageClass`). Callers matching type names as strings must update to the new prefix.
- Bumped `fraktor-actor-port` to `0.1.0` and versioned the execution host link symbol (`__fraktor_actor_port_execution_host_v0_1_0`).

### Added

- Added the deadline clock port `fraktor_actor_port::{DeadlineTimer, deadline_timer, DeadlineDecision, DeadlineJob}` and `define_execution_host!(Host, deadlines)` to register both the execution host and deadline clock from a single provider (#931 S10 A2). An `ActorSystem` built with the kernel `blocking-api` feature requires a deadline clock even if `ask` is never called. In the `std` bundle, `fraktor-actor-adaptor-std` supplies the deadline clock. Without `blocking-api`, the single-argument form `define_execution_host!(Host)` continues to work.
- Made `fraktor_actor_port::define_execution_host!` a public API (removed `#[doc(hidden)]`), documented both macro forms and the exactly-one-host-per-binary link rule, and added runnable examples for each form. Binaries depending on the `fraktor-actor` bundle do not call this macro directly because the bundle invokes it.
