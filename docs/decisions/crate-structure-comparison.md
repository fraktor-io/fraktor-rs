# Crate Structure Comparison (Plan A Mapped / Plan B Layered / Plan C Mapping-Based Hybrid)

English | [日本語](crate-structure-comparison.ja.md)

Status: **Accepted (2026-11-11, user approved): Plan C (mapping-based hybrid) + Port & Adaptor**. Note that `fraktor-actor` migrated to Stage 2 (crate split: `fraktor-actor-port`, `fraktor-actor-kernel`, `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-actor`, later adding `fraktor-actor-kernel-domain`) in #931 S10 on 2026-12-04 (authoritative design: `docs/design/issue-931-crate-split.md`).
Figures were recalculated from the baseline ledger (Pekko v1.7.1).

## Baseline Facts

- 29 modules contain main sources (474,887 lines total); top modules are `stream` (75,064), `remote` (68,021), `actor` (61,130), `distributed-data` (53,210), and `cluster` (32,105).
- Those 29 modules include non-library modules: `bench-jmh` (benchmarks, 8,990 lines), `multi-node-testkit` (multi-JVM test harness, 8,453 lines), `docs` (2,458 lines), `osgi` (440 lines), `slf4j` (208 lines, logging binding), and `serialization-jackson` (1,991 lines, Jackson binding).
- 10 modules are test-only (`actor-tests` 177, `stream-tests` 254, `actor-typed-tests` 117, `persistence-typed-tests` 50, etc.). Separating tests into dedicated modules is an sbt convention in Pekko that does not match Rust conventions.
- Module dependencies form an acyclic 152-edge DAG. Ledger rollups are defined per module (approved graph model).

## Plan A: 1:1 Pekko Module Mapping

Map every module with main sources to one crate, and map test-only modules to test crates.

- **Pros**: 1:1 auditability between ledger modules and crates; `write_scope` derives mechanically from `(module, package)`; crate dependencies mirror Pekko's module DAG so layer violations fail at compile time; smaller crates reduce TAKT write conflicts and compile in parallel.
- **Cons**: ~39 crates increase workspace overhead and public API surface (cross-crate internal helpers must become `pub`); mirrors JVM/sbt-only splits (`osgi`, `slf4j`, `bench-jmh`, etc.).

## Plan B: Layered (Legacy `fraktor-rs` Style)

Split crates by layer (`core` / `adaptor`) per domain (`actor`, `stream`, `persistence`, `remote`, `cluster`, etc.) without mirroring Pekko module boundaries.

- **Pros**: Fewer crates, idiomatic Rust boundaries, `pub(crate)` internal sharing, natural `no_std` layering.
- **Cons**: Requires maintaining a separate mapping table from Pekko `(module, package)` to Rust write scopes (also flagged in the Fable proposal). Module pass rates in the ledger no longer align with crate boundaries; maintaining structural rules proved heavy in legacy `fraktor-rs`.

## Plan C: Mapping-Based Hybrid (Recommended)

Start from Plan A's 1:1 mapping and exclude non-mapped modules via finite category rules rather than ad-hoc per-module choices:

1. **Map core library modules 1:1 to crates** (`fraktor-actor`, `fraktor-actor-typed`, `fraktor-testkit`, `fraktor-stream`, `fraktor-remote`, `fraktor-cluster`, `fraktor-persistence`, etc. — roughly 23 crates).
2. **Fold platform and binding modules**: exclude `osgi`; fold `slf4j` into `actor` logging facade adapters (`log` / `tracing`); defer `serialization-jackson` as an optional `serde` crate; move `bench-jmh` to `benches`; keep `multi-node-testkit` out of scope (matching the exclusion of multi-JVM nodes).
3. **Do not create crates for test-only modules**: place ported tests under the target crate's `tests/` directory, 1 node (test class) = 1 file, recorded in `rust.test_file`. Multi-crate test modules such as `actor-tests` live under their primary target crate (`actor`) using `testkit` as a dev-dependency.
4. **Fix `write_scope` derivation**: Pekko `(module, package)` maps mechanically to the implementation crate or to Rule 3's test location.

Benefits:

- Node = test file = compilation unit (each integration test file is a separate target), structurally resolving Fable Risk 6 (a compile error in one node tainting other nodes' status).
- Mapping stays closed under finite category rules without a continuously maintained lookup table.
- Crate boundaries mirror Pekko's DAG, aiding both parallel TAKT goal isolation and parallel compilation.

Remaining weaknesses (shared with Plan A):

- Cross-crate internal helpers become public APIs; mitigate with deliberate public surfaces and `#[doc(hidden)] pub` conventions (a candidate rule for `syn-check`).
- Coarse Pekko modules (e.g., `distributed-data`: 53,210 lines in 27 files) are organized via internal module structure first and split later if needed.

## Relationship to Other Decisions

- **Ownership model (`accepted`)**: Executor lives inside `fraktor-actor`; shard-boundary channels stay within the crate, compatible with Plan C.
- **Provisional runtime policy**: Swapping boundary implementations is internal to the crate.
- **`no_std` (pending at decision time)**: Plan C accommodates `no_std` by separating `kernel` and `std` layers inside a crate and splitting crates locally per target crate when required.

## Relationship to Port & Adaptor (Orthogonal Axis)

The essence of legacy `fraktor-rs`'s `core` / `adaptor-std` split is **Port & Adaptor (dependency inversion)** rather than crate count: `core` stays `no_std` and platform-agnostic, defining ports (traits) for clock, scheduling, and I/O implemented by `adaptor`. Plans A–C decide horizontal slicing (modules to crates); Port & Adaptor decides vertical dependency direction inside crates.

Two concrete reasons make Port & Adaptor valuable even before `no_std`:

1. **Test determinism**: Pekko tests rely heavily on time (`Thread.sleep` x295, `eventually` x108, `TimingTest` x271). Abstracting `Clock` and `Scheduler` as ports enables virtual-time adaptors for deterministic test porting.
2. **Provisional runtime policy is itself a port**: A custom executor with swappable boundary implementations requires scheduling behind a port; without ports, it remains a paper-only promise.

Three adoption stages:

- **Stage 1 (intra-crate modules + `syn-check`)**: Split each crate internally into `kernel` (platform-independent, defines ports) and `adaptor` (`std` impls), enforced by `syn-check`'s `port-adaptor-boundary` rule without adding crates.
- **Stage 2 (crate split)**: Split into dedicated `core` and `adaptor` crates so `rustc` enforces `no_std`. Apply selectively to crates that genuinely require `no_std` (starting with `actor`).
- **Stage 3 (full split)**: Apply Stage 2 across all crates (justified only if embedded `no_std` is required everywhere).

### Revised Recommendation: Plan C + Stage 1 by Default, Stage 2 Per-Crate as Needed

- Default to Stage 1: define platform ports (`Clock`, `Scheduler`, `Random`, etc.) upfront and enforce boundaries via `syn-check`.
- Promote individual crates to Stage 2 once `no_std` requirements are confirmed; migration stays localized per crate.
- Stage 1 relies on `syn-check` rather than `rustc`, which is acceptable because `syn-check` is mandatory in automated verification.

## Recommendation

Adopt Plan C (mapping-based hybrid) combined with Port & Adaptor Stage 1, keeping Plan A's ledger auditability while dropping JVM-only artifacts via category rules and avoiding Plan B's mapping maintenance burden. Apply Port & Adaptor across all crates as a dependency-direction discipline, and reserve Stage 2 crate splits for crates with confirmed `no_std` requirements.

## Addendum (2026-12-04): Migration of `fraktor-actor` to Stage 2 Crate Split via #931

Following confirmation of `no_std` requirements on 2026-11-26, #931 (`docs/design/issue-931-crate-split.md`) migrated `fraktor-actor` to Stage 2 crate splitting, establishing the current workspace layout (`fraktor-actor-port`, `fraktor-actor-kernel-domain`, `fraktor-actor-kernel`, `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`, `fraktor-actor`, plus `fraktor-actor-typed`, `fraktor-testkit`, and `fraktor-testkit-typed`). CI enforces `no_std` builds for `thumbv7em-none-eabihf` (`kernel-no-std`) and crate dependency directions.
