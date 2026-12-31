# Pekko Porting Rules

English | [日本語](porting-rules.ja.md)

Summary of porting rules grounded in Apache Pekko v2.0.0 test specs. For detailed type mappings and design rules, see [porting-and-design.md](porting-and-design.md).

## Porting Discipline

- Prioritize Pekko v2.0.0 semantics over raw speed; never weaken or alter semantics for performance. Reproduce JVM and Scala quirks that Rust can represent faithfully without asking; escalate only when dropping or weakening behavior. Narrowing nondeterminism within the range permitted by Pekko tests and docs is allowed only when it is not documented or guaranteed as a user-facing API promise, whereas accidental strength from internals (such as synchronous global ordering in a single-threaded executor) is a structural divergence that must be fixed. Measure and report performance, but block work only on correctness criteria.
- Consult the Scala and Java to Rust type mapping rules in [porting-and-design.md](porting-and-design.md#3-mapping-failure-null-and-exceptions-to-rust-types).
- Test-first: do not write implementation code before observing a failing (red) test.
- Do not edit ported test files during implementation to make them pass. If a ported test is wrong, revisit the test against the upstream spec first.
- Do not weaken ported tests (dropping assertions, rounding cases, or using approximations is allowed only when semantics are platform-dependent, and even then requires an explicit human-approved exclusion proposal).
- Build untyped (classic) capabilities before layering typed capabilities on top.
- Do not copy GPL, LGPL, or AGPL code (including OpenJDK sources) or translate Java sources verbatim. See [coding-rules.md](coding-rules.md) and [porting-and-design.md](porting-and-design.md).
- Record any temporary divergence in `docs/pekko-differences/<issue>-<slug>.yaml` with a tracking issue before merging. Do not merge undocumented divergences.

## Ledger and Goal Tracking

- `ledger/nodes.yaml` is the source of truth for porting progress. Each node corresponds to one upstream test class, and its `id` is the Pekko repository-relative path.
- State transitions follow `unported -> red -> green`. Only humans decide `do_not_port` and case exclusions; agents may only propose them and must never write unapproved exclusions to the ledger.
- Approved exclusions require both `approved_by` and `approved_at` in `cases.excluded`. `do_not_port` and `not_built` entries (including rationale, Rust alternative, and approval in `cases.not_built`) are also decided exclusively by humans. See `docs/decisions/ledger-schema-draft.md`.
- Record exact counted case numbers in `cases` rather than approximations.
- Check goal completion via the exit code of `python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal <goal-id>`.
- For nodes with `rust.cases_outside_test_file` or `rust.tests_not_counted`, map each main-file test unambiguously to its upstream case with `// <heading>: <case>` or section heading + `// "<case>"`, and list each `tests_not_counted` function individually (#463).

## Crate Layout and Ownership Model

- Map upstream Pekko library modules to crates under `crates/`. Follow [coding-rules.md](coding-rules.md) for crate boundaries, Port & Adaptor separation, and `tools/syn-check` rules.
- **Module per Pekko source file (#1077)**: When more than one public type is ported from one Pekko source file, those types become leaves of a submodule named after that file in snake case (for example, the types of `FSM.scala` go under `fsm/`, with `fsm.rs` as its entry point). A Pekko source file from which only one public type is ported becomes a leaf of the package module. Decide the placement when the first type of the file is ported. This keeps a package within the `package-cohesion` limits of `tools/syn-check` (see [tools/syn-check/README.md](../../tools/syn-check/README.md#package-cohesion-と-cohesionlock)).
- **Ownership model (accepted)**:
  - Default to single ownership in the executor plus handle types. `ActorRef` equality and hashing are defined by ID and incarnation/generation. Multi-threaded dispatchers may hold `Arc<Mailbox>` on the sender side to avoid per-delivery registry table locks (budget: one `Arc` per cell actor; clone once per scheduling reservation, never per processed message). Never store `Context`; borrow it as `&mut` during message handling.
  - Restrict `Arc` / `Rc` to unavoidable sharing boundaries (control plane, cross-thread sender handles, `Weak` back-edges). Use `Rc` only within a single shard. Back-edges from a mailbox to the dispatcher, system, or dead letters must use `Weak` or IDs (one approved exception: a mailbox on a pool keeps its executor and its system strongly in an `ExecutorLink` until it closes, 2026-12-26, #101), closing a mailbox must drain its queue to dead letters to prevent `Envelope` sender cycles, and termination tests must verify mailbox deallocation (`Weak::upgrade().is_none()`).
  - Represent parent-child relationships, DeathWatch, and subscriptions in ownership tables/registries rather than shared-pointer graphs.

## Spec Porting Standards

- Place one ported spec file per ledger node under the target crate's `tests/` directory (actor specs live under `crates/actor/bundle/tests/`). Include a header comment citing the upstream baseline tag and path (for example `Pekko v2.0.0: actor-tests/src/test/...`).
- Name Rust tests so correspondence to upstream test names and case splits is traceable.
- Prefer virtual time over `port` traits instead of real-time sleeps; when real-time waits are unavoidable, apply `FRAKTOR_TEST_TIME_FACTOR`.
- Tests must exercise production APIs rather than re-implementing behavior inside private test doubles.

## New Kernel Types

When a PR adds a non-test type under `crates/*/kernel/src/`, its description must answer this question for each type: **which runtime concern does the type depend on?** The runtime concerns are:

- [ ] shared mutable state
- [ ] interior mutability (`Cell`, `RefCell`, locks, atomics)
- [ ] trait objects
- [ ] a port for the clock, random numbers, or I/O
- [ ] a handle of an actor or an execution host (`ActorRef`, `ActorContext`)

If the type depends on none of them and carries an invariant or a pure decision, place it in `crates/<group>/domain` with Lean 4 proofs instead. See [Domain object placement](porting-and-design.md#6-module-structure-naming-boundaries-and-structural-rules) (#3844).

## Equivalence Review Criteria

When reviewing ported tests and implementations against Apache Pekko v2.0.0, verify four dimensions with explicit upstream `file:line` citations (or [coding-rules.md](coding-rules.md) citations for design principles):

1. **Porting fidelity**: No dropped cases (exact match against counted upstream cases), no weakened assertions or relaxed waits, and no approximations where upstream checks exact values.
2. **Behavioral compatibility**: API shape, semantics, error handling, and boundary conditions (empty, maximum, overflow) match upstream Pekko v2.0.0.
3. **No test-fitting shortcuts**: No hardcoded branches tailored to pass specific tests and no undocumented behavioral extensions.
4. **Rich domain model and domain primitives**: Domain types validate invariants in their `impl` and keep behavior with data instead of leaking into free functions (see [coding-rules.md](coding-rules.md)).
