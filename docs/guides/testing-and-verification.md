# Testing, Spec Porting, Quint / MBT, and Bug Shift-Left

English | [日本語](testing-and-verification.ja.md)

This guide defines the development rules for porting upstream specs, ledger counting, Quint and MBT, bug shift-left, and license attribution.

## 1. Failing Ported Spec Cases and `#[ignore]`

- When an upstream spec reuses the same instance across operations, the Rust test must reuse the same instance too. For example, when testing repeated materialization of the same stream blueprint, recreating the blueprint each time fails to verify reusability. If reuse is not yet possible, record the upstream case and gap in an issue. See [Stream Blueprint Reuse](../design/issue-2504-stream-blueprint-reuse.md).
- Ported upstream spec cases that currently fail may land on `main` with a tracking `bug` issue and `#[ignore = "<open bug issue URL>"]`.
- Never add an unreasoned `#[ignore]` (including inside `cfg_attr`); this is mechanically checked by `scripts/check_ignored_tests.py`.
- The PR that fixes that `bug` must remove the corresponding `#[ignore]` **in the same PR** (mechanically checked by CI's `Ignored tests name no issue this PR closes`).
- Any added `#[ignore]` reason referencing an issue must name an open issue. If that issue closes between PR creation and merge, the same check fails both the PR and `merge_group` (it inspects only ignores added in the diff; #1923). Non-issue reasons (such as `requires quint CLI on PATH`) are exempt.
- Cases still marked `#[ignore]` are not counted as ported in the ledger.
  - Source: Owner (2026-12-06, #1557).

### Applying Time Dilation to Real-Time Waits

Apply `FRAKTOR_TEST_TIME_FACTOR` (for example via `TestKitSettings::dilated`) to real-time waits and timeouts such as `thread::sleep`, `expect_no_message_within`, and `try_await_result`. When an API applies dilation internally to its argument, let the API handle it. `Duration::ZERO` and virtual-clock advances are exempt.

When modifying time-dependent tests or speeding up tests, verify that the modified tests pass reliably under `FRAKTOR_TEST_TIME_FACTOR=2.0`. The fast-gates check [check_test_time_factor.py](../../scripts/check_test_time_factor.py) detects raw `Duration` values passed to undilated waits.

The guaranteed range for this repository's CI and local test runs is `1.0` to `3.0` (default `1.0`, local verification `2.0`, CI `3.0`; #100):

- **Values below `1.0` are not guaranteed by CI**: factors `< 1.0` shrink waits below the 10 ms timer-wheel tick and thread scheduling latency, which can cause timing-sensitive tests in this repository to fail.
- **Pekko-compatible validation**: both `FRAKTOR_TEST_TIME_FACTOR` and explicit API overrides (`TestTimeFactor::new`, `TestKitSettings::with_time_factor`) follow Apache Pekko v2.0.0 (`TestKitExtension.scala:35-37`, `TestKitSettings.scala:69-71`): any finite positive value (`> 0.0`, including `< 1.0`) is accepted as-is, and non-positive (`0`, negative), non-finite (`NaN`, `inf`), or unparseable values panic.
- **Upper bound and `Duration` overflow**: finite values `> 3.0` still scale timeouts, though full-suite completion is not guaranteed by CI. Whenever `dilated` multiplication exceeds `Duration::MAX` (for example `1e300` or multiplying `Duration::MAX`), it saturates to `Duration::MAX` instead of panicking.

### Manually Driving the Scheduler in Tests

When testing delivery on a real system, install a controllable `fraktor_actor_port::Clock` via `ActorSystem::set_clock` and register the task on `ActorSystem::scheduler()`. Advance the clock past the deadline, and drive the system with `run_one` or `run_until_idle`. No thread moves the timer wheel of such a system, so the delay starts at the scheduling call, whenever the system is driven next.

For example, in a system with a 10 ms tick, register a 50 ms delayed delivery via `schedule_once_message` at 0 ms. Advancing the clock to 60 ms and calling `run_until_idle` delivers the message. The wheel rounds a deadline up to a tick, so advance the clock by a tick more than the delay. See `ControlledClock` and `World` in [hand_driven_timing_test.rs](../../crates/actor/bundle/tests/hand_driven_timing_test.rs).

As in Pekko, a scheduling call only queues its task when a thread moves the wheel, and when the `LightArrayRevolverScheduler` belongs to no system. The delay then starts at the step that takes the task out of the queue.

To test callbacks in isolation, construct a standalone scheduler via `ManualScheduler::new()` from the testkit. Registering a callback with `schedule_once` measures its delay from that scheduler's current clock time, and calling `time_passes` advances its clock and executes due callbacks inline.

## 2. Ledger Counting Rules

- **Two-level counting**:
  - **Case count (per case)**: Only cases observing a behavioral divergence from upstream and cases still marked `#[ignore]` are excluded from the ported case count.
  - **Node `green` status (per node)**: Any node with even one diverging case, one remaining `#[ignore]` case, or a temporary divergence in the feature itself must not be marked `green`.
  - Source: Owner (2026-12-06, #1609, `docs/pekko-differences/README.md`).
- **Component or system**:
  - Count a case that Pekko runs on the component alone when the port runs it on the component alone too.
  - Count a case that Pekko runs through an actor system, a real transport or the real scheduler only when the port goes through that part too. It does not when the test does the part's work by hand, for example carries a handshake message from one side to the other or calls a timer's callback. A virtual clock behind the scheduler of the running system is allowed.
  - "That part" is the part whose behavior the case checks. A timer that a component owns belongs to the component: when Pekko runs the component alone, the test may fire that timer or move a virtual clock. When the case checks a component that belongs to a running system, the system is the part.
  - A system that the test drives by hand (`run_until_idle`) is still a system for this rule. Which threads run it is covered by "Replay on a multi-thread system" below.
  - This applies to new and changed ports, and to existing ports when someone finds such a case.
  - Source: follows from the owner's decision to keep Pekko's execution model and semantics (2026-12-23).
- **`kind: fixture` criteria**:
  - Nodes with 0 cases in upstream v2.0.0 that exist purely as shared test bases (base classes, traits, helpers inherited by other tests) may be excluded from the denominator as `kind: fixture` (does not apply to TCKs, files containing test definitions, `CompileOnly`, docs, or Java APIs).
  - Because this changes the pass-rate denominator, obtain human approval before marking any node `kind: fixture` ([docs/decisions/ledger-schema-draft.md](../decisions/ledger-schema-draft.md)), verifying each node individually and documenting the evidence in the PR.
  - Source: Owner approval (2026-11-25), `docs/decisions/ledger-schema-draft.md`.

## 3. Quint and MBT

The authoritative reference for per-layer MBT definitions (Plan B), acceptance conditions, the extended `mbt-replays/*.json` schema, and structural quality gates is [docs/design/mbt-definition-and-gate.md](../design/mbt-definition-and-gate.md). For structural and operational details, see [coding-rules.md](coding-rules.md) and [docs/design/issue-1341-registry-split.md](../design/issue-1341-registry-split.md).

- **Require MBT on bug fixes**:
  - Fixes and ports involving state transitions, ordering, locking, reentrancy, or concurrency must extend an existing `crates/*/specs/*.qnt` (or create a new one) and include both a Rust replay (`*_mbt_test` or fixture replay) and a negative control (confirming the Rust replay rejects a mutated/pre-fix version) in the same PR.
  - Source: Owner (2026-12-04).
- **1:1 mapping between `.qnt` and MBT**:
  - Every executable `.qnt` must connect 1:1 to a corresponding Rust MBT replay. Spec libraries and checker-only inputs follow the definition criteria linked above.
  - Source: Owner (2026-12-03, 2026-12-04).
- **Replay on a multi-thread system**:
  - When the behavior depends on a dispatcher starting the work, for example on a mailbox being scheduled after a message arrives, at least one replay runs on a multi-thread system and never drives it by hand (`run_until_idle`, `run_one`). A hand-driven run also does work that nobody would schedule in production, so a forgotten wake-up stays hidden.
  - This replay comes in addition to the virtual-time replay. For a `no_std` kernel, it goes into the tests of an adaptor or bundle crate that supplies the threads, such as `crates/actor/adaptor-std/tests/` or `crates/actor/bundle/tests/`.
  - This applies to new replays and to replays that a change edits. Existing replays need no sweep.
  - Source: follows from the owner's decision to keep Pekko's execution model and semantics (2026-12-23).
- **`.qnt` authoring principles**:
  - Encode the behavior promised by Apache Pekko v2.0.0 tests and docs in Quint. Even when modifying or adding behavior without state transitions or ordering, capture the corresponding values or decisions in `.qnt`.
  - Record upstream-case-to-Quint links in `specs/requirements/<domain>/links.yaml`, identifying upstream cases by `ledger/nodes.yaml` node ID and case name. When excluding a case or recording an environment difference, record the reason and approval evidence.
  - Author and update Pekko-compatible `.qnt` specs solely from upstream Pekko v2.0.0 code and tests so implementation quirks do not leak into the specification.
  - Exception: For Rust-specific paths with no upstream Pekko counterpart (such as dropping a Future on a Tokio worker in `crates/actor/adaptor-tokio/specs/interface/tokio_tick_shutdown_contract.qnt`) or when adding failure paths for concurrency/retry bugs to an existing `.qnt`, you may inspect and model the target Rust path. Whenever a path has no upstream counterpart, state that explicitly in `.qnt` comments and in the PR body (or design doc).
  - At the top of every new or edited `.qnt`, name the Pekko v2.0.0 file and lines it corresponds to and what it changes on purpose and why. If Pekko has no counterpart for the spec or for a part of it, state that. See [The Pekko source and the intended differences](../design/spec-kind.md#11-the-pekko-source-and-the-intended-differences).
  - Source: Development principles (2026-11-29, owner approval 2026-12-01), `docs/guides/coding-rules.md`; for the statement at the top of a `.qnt`, Owner (2026-12-23).
- **Four Quint acceptance criteria**:
  - Never treat a passing Quint run alone as sufficient evidence. Document all four items in the design doc or PR body: (a) a deliberately broken mutant triggers `[violation]` (counterexample) for each invariant (showing the invariant detects the mutation; check premise reachability separately if non-vacuity is required), (b) every action fires at least once during execution, (c) a mapping table between spec states/actions and production Rust state/functions, and (d) verification bounds (limits, exclusions, and uncovered space).
  - Source: Owner note (2026-11-28), owner approval (2026-12-01).
- **Negative-control matching**:
  - For every negative control (mutation representing pre-fix behavior), assert the exact first diverging action and state difference. Simply observing "failed somewhere" does not qualify as rejection.
  - Source: Development rules (#980, `docs/guides/coding-rules.md`).
- **PR body MBT evidence / exemption notation**:
  - List one line per closed `bug` issue in the PR body using the exact format accepted by `scripts/bug_pr_mbt.py`: `MBT #N: <target ID, run, or test name>` when MBT applies, or `MBT Exempt #N: <reason>` for stateless text/value-only fixes (#877 category C) backed by a normal regression test.
  - Source: CI rules (#877, `.github/workflows/bug-pr-mbt.yml`).
- **One file per registry entry**:
  - Add new entries as one file each under `ledger/mbt-targets/<ID>.json`, `mbt-replays/<replay-ID>.json`, and `quint-verify/<spec>.json`. Monolithic files (such as `mbt-targets.json`) are deprecated (#1417); do not append to them.
  - Source: Design and implementation (2026-12-06, #1341, #1417, #1458, `docs/design/issue-1341-registry-split.md`).
- **Standardize new MBT replays on `quint-connect` (#2158)**:
  - Backward-compatibility shims and silent grandfathering layers are forbidden. Any unavoidable temporary legacy-compatibility / freeze mechanism (such as `mbt-replays/frozen-fixtures.lock` while burning down legacy fixtures) must continuously emit visible per-item `warning[...]` diagnostics (matching `tools/syn-check`) plus GitHub Actions `::warning::` annotations on every run so the debt can never be buried, and must be deleted once it reaches 0.
  - Every new MBT registration in `mbt-replays/*.json` must use `"mode": "quint-connect"` (spec-driven ITF trace generation and replay at test time) instead of adding new pre-committed JSON fixtures.
  - Existing legacy `"mode": "fixture"` registrations are temporarily frozen in `mbt-replays/frozen-fixtures.lock` (strictly non-increasing) and follow migrate-on-touch: modifying a frozen fixture JSON or a frozen registration's semantic fields (`spec`, `test`, `mode`, `fixture`/`fixtures`, `generator`) requires migrating it to `"mode": "quint-connect"` (and removing it from `frozen-fixtures.lock`) or declaring an approved exception. On every passing run while legacy entries remain, `xtask mbt-replay-policy` emits `warning[legacy-fixture-compat]` per frozen entry and a GitHub Actions `::warning::` annotation; when 0 entries remain and the lock file still exists, it emits `warning[empty-legacy-compat-lock]` until the file is deleted.
  - Approved exceptions outside `frozen-fixtures.lock` are limited strictly to `fixture_exception_kind` in `{"simulation", "cli-replay", "negative-control"}`, accompanied by a non-empty single-line `fixture_exception_reason`, an existing `generator` regeneration script/tool, and a matching 1:1 row in [docs/verification/mbt-fixture-exceptions.md](../verification/mbt-fixture-exceptions.md). Enforced on every diff by `xtask mbt-replay-policy`.
- For frozen or approved-exception fixture specs backed by `scripts/quint_run_fixtures.py`, define one `FIXTURE` per spec in `scripts/quint_fixtures/<name>.py` (`actor_fixture` for default actor paths or `Fixture(spec=..., out=..., ...)` for custom paths) and run `python3 scripts/quint_run_fixtures.py <name>` (`--check` to verify regeneration).
- **Role of mutation testing (`cargo-mutants`)**:
  - Use `cargo-mutants` alongside `.qnt` mutants and hand-written mutations according to purpose. Because `cargo-mutants` is heavy, it is not a required PR gate; run diff-scoped checks on PRs and full runs manually or on schedule.
  - Source: Owner (2026-12-05, #1007, #1016).

### Matching Concurrency at Observable Boundaries

For concurrent primitives that cannot be paused at intermediate states without altering production code, drive the real implementation and assert at each observable boundary. For example, for inter-thread notifications, do not add type parameters to pause between atomic operations; observe real waiting and completion instead. See [PR #2443](https://github.com/fraktor-io/fraktor-rs/pull/2443).

- In the PR body and test comments, classify every step of every run into: steps directly observable at that point, steps verified together at the next observable boundary, and steps unreachable in the real system. For any excluded run, state the reason and the coverage provided by `quint test` or Apalache.
- Replace fixed-duration sleeps with synchronization or observation confirming actual progress. Run against the pre-fix or mutated implementation and record the first diverging step and state.
- Register entries in `mbt-replays/` and `ledger/mbt-targets/` as usual. This approach applies to custom concurrency models; for excluding upstream Pekko cases, follow [Criteria for Excluding Java / Scala-Specific Cases](porting-and-design.md#4-criteria-for-excluding-java--scala-specific-cases).

### Judging `quint-connect` Mutants in Every Trace

`quint-connect` 0.1.2 replays traces in an order that depends on the machine, and stops at the first divergence. A negative control must not depend on which trace that is (#2311, #2323).

- **Cause**: Quint writes one ITF file per trace into a temporary directory. `src/trace/iter.rs` returns the files in the order of `std::fs::read_dir`, without sorting them, and `run_test` in `src/runner/mod.rs` returns at the first step or state that disagrees. The file system decides that order. The same seed gives the same traces on every machine, but the first divergence can come from a different trace.
- **Effect**: The verdict on a correct specification does not change, because it passes only if every trace agrees. The verdict on a mutant changes if the test looks only at the first divergence and several traces diverge in different ways.
- **Choose one of these forms for a negative control**:
  - **Replay every trace.** Record the first divergence of each trace, continue with the next trace, and compare all of them with a list that gives a reason for each accepted divergence. Fail on a divergence that is not listed, and on a mutant that never diverges. [replay.rs](../../crates/edge/kernel/tests/edge_kernel/replay.rs) is the model to follow. Use this form when random walks should find the broken rule, or when a rule can show itself in several ways.
  - **Replay one named `run` at a time.** Use `TestConfig` with `max_samples: Some(1)`, so that there is only one trace. Use this form when a short, fixed scenario shows the broken rule in exactly one way.
- **Remaining limit**: When a replay fails, the trace that is reported first can differ between machines, also for a correct specification. Look at the results of all traces before you decide on the cause.

### Getting the Cached ITF Traces

Cached replays (`FRAKTOR_MBT_MODE=cache`) read `itf-cache/traces/`, and `itf-cache/manifests/` records the SHA-256 of each trace. Run these commands as `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache <command>`. All options are in the [ITF Trace Cache](../../tools/xtask/README.md#itf-trace-cache) section.

- **Traces are missing**: Run `fetch`. Without credentials it uses the public mirror. Add `--generate-missing` to let Quint make what no source has, or `--offline` to send nothing.
- **`[HASH_MISMATCH]`**: A local or a fetched trace is not the recorded one, and the command wrote nothing in its place. Never edit a hash to pass. Renew the entry with `generate` if the spec changed, or delete the local file and run `fetch`.
- **A new mutant from an edited spec**: Run `generate --mutant-edits <json-path> <entry-id>`. It records the edits as `mutant_edits` in the entry, so that the trace can be made again without a patched spec. Use `--mutant-spec` only when literal replacements cannot express the mutant.
- **A large trace**: `size-cap` fails on a trace above 1 MiB. Make it smaller with fewer steps or samples. It adds no row to the lockfile for a new trace.

### Checking Quint Budgets and CI Timeouts

- `timeout_sec` in `quint-verify/<spec>.json` is the authoring budget per spec (default: 60 s). Sharded runs warn above 80% of the budget (default: 48 s) and time out at `max(120, timeout_sec)` seconds. Full runs use `full_max_steps` and `full_timeout_sec`, falling back to `max_steps` and `timeout_sec`, and warn above half the timeout. See [Quint Verify](../../.github/workflows/quint-verify.yml) and [quint_time_margin.py](../../scripts/quint_time_margin.py).
- Verify modified specs at the same step count as CI Full, recording the step count, environment, and elapsed time. To measure timing changes, alternate before/after runs under identical conditions.
- If a new invariant exceeds its time budget, shrink the state space or quantification scope or split the spec; never raise the timeout solely to fit a new invariant. If an existing verification gap cannot be closed now, keep the requirement and link the GAP in `links.yaml` to a tracking issue.
- Always parenthesize boolean expressions on the right-hand side of assignments (`x' = (a or b)`). Confirm `[ok]` on the valid spec and `[violation]` on the targeted invariant for the negative control. See [Parenthesizing Boolean RHS in Quint Assignments](../verification/spec-ambiguities-and-pitfalls.md#parenthesizing-boolean-expressions-on-the-rhs-of-quint-assignments).

### Review Questions for a Quint Spec

The `// spec-kind:` line of a spec decides which questions apply. The rules behind them are in [Spec kinds](../design/spec-kind.md).

For an API spec (`interface`):

1. Do the Pekko lines in its header, its `*Spec` tests first, support each promise?
2. Does the change weaken or remove a promise? Which Pekko line shows that the old one was wrong?
3. What does the replay leave out, and why? "fraktor differs" is no reason.
4. Did the owner give the approval that a `CAUTION` cites, for this difference? `xtask qnt-spec-lint` checks only that the entry in `docs/pekko-differences/` has the issue and the day.

For an internal spec (`boundary`, `impl`):

1. Does it name the Pekko files and lines it follows? A structure that Pekko does not have goes to the owner before it is built.
2. Does each step tell the contract what really happens in it?
3. Does each positive run that `quint test` replays end in `.expect(... invariant)`?

For a new spec that gets a row with a reason: is the reason one of [the cases the design allows](../design/spec-kind.md#51-when-a-new-spec-may-get-a-row)? They are an urgent bug fix, a contract that another open pull request is changing, a `quint verify` that does not fit its time limit with the contract, and a listed spec that has moved (`moved from <old path>`). "There is no contract yet" is no reason, because the contract can be written in the same pull request. A trial contract for `router_deadline_booking.qnt`, a model of 424 lines, took 67.

Source: Owner (2026-12-24).

## 4. Bug Shift-Left

For taxonomy, types, and checker details, see [Bug Shift-Left Definition](../design/bug-shift-left.md) and [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping).

### `bug` vs `enhancement` Classification Boundary

Apply the `bug` label — and the §4.1 shift-left feedback workflow — only to:

1. **Production crate defects (`crates/*`)** affecting public behavior, invariants, memory/concurrency safety, or Apache Pekko v2.0.0 compatibility.
2. **Real operational, CI, or public-artifact failures**: broken `main` CI, silent green on failure, false-pass required checks, or broken public documentation/badges.

Use `enhancement` (combined with `ci`, `area:formal-verification`, or `security` as appropriate) — **not** `bug` — for:

1. **Internal checker/linter hardening** (`tools/xtask`, `tools/syn-check`, workflow static parsers) against theoretical syntax edge cases or hypothetical adversarial workarounds that do not occur in current CI or repository usage.
2. **Porting/migration subtasks** (such as Python -> Rust `xtask` ports), file-rename debt burn-downs, and refactor splits — even when spawned from a parent `bug` issue. Never mechanically inherit the `bug` label onto migration, refactor, or hardening child issues.

### Shift-Left Workflow for `bug` Issues

- When filing a bug in Quint-modeled behavior, test a mutation reproducing the failure against the target `.qnt` and record the result in the issue. If no invariant breaks or no spec exists, add the missing spec coverage to the acceptance criteria, and include a negative control proving the invariant catches the failure in the fix PR.
- Stateless text/value-only fixes without state transitions or decision logic are exempt from the 4-category feedback loop and verified with normal regression tests. Bugs outside Quint and Lean follow Principle 3 in §4.1; `unsafe` synchronization bugs are verified with Miri.
- Every PR closing a `bug` issue must identify the earliest stage that could have caught the bug (design, spec, Quint, static analysis, test strength, review, or CI/ops) and add a check at that stage in the same PR or file a follow-up issue rather than merely patching the symptom.
- When fixing a bug, look once for other entry points with the same cause, and name in the PR body what was looked at. Source: comparison with Pekko (2026-12-23).
- Place a `## Shift-Left Analysis` section in the PR body. For each closed bug `#N`, write a `Stage #N:` line naming exactly one stage (`Design`, `Spec`, `Quint`, `Static Analysis`, `Test Strength`, `Review`, or `CI/Ops`), and on a separate line write `Added check #N:` with the backtick-quoted file path from the PR diff or a follow-up issue number (or `Reason not added #N:` with the rationale if no check is added). See [scripts/bug_pr_shift_left.py](../../scripts/bug_pr_shift_left.py).
  - Source: Owner (2026-12-06).

## 4.1. Three Principles for Feeding Bugs Back into Quint, Lean 4, MBT, and Static Analysis

To ensure bug-fix lessons strengthen specs, proofs, real-path tests, and static checks rather than stopping at one-off tests, follow these three principles for issues classified as `bug` under §4 (do not trigger §4.1 cascading sub-issues for `enhancement` checker-hardening, migration, or refactor work):

### Principle 1: 4-Category Escape Classification and Same-PR Feedback

In every bug-fix PR body and report, classify why the bug escaped existing verification into one of four categories:

| Category | Escape Cause | Required Same-PR Feedback |
|---|---|---|
| (1) | Missing intermediate state or abnormal transition in the spec | Extend the target `.qnt` states, transitions, and invariants and add a negative control |
| (2) | Pure decision logic buried inside locks/procedural code, or missing Lean proof on an extracted pure function | Extract into a `*-domain` crate if needed and prove boundary theorems in Lean 4 |
| (3) | MBT called mocks or internal helpers instead of production public APIs and real runtime wiring | Replace with a real-path MBT exercising production public APIs and real runtime wiring |
| (4) | Outside Quint and Lean (real thread preemption, lock ordering, memory ordering, `unsafe`) | Encode in `tools/syn-check` or Miri checks per Principle 3 |

For categories (1)–(3), adding a one-off regression test alone is insufficient; complete the corresponding feedback action in the same PR. Stateless text/display/value-only fixes (category C in #877, exempt from MBT in §3) are exempt from the 4 categories; state the exemption and include a standard regression test checked against the upstream spec.

### Principle 2: 3-Point Rust-Specific Abnormal-Transition Checklist for `.qnt`

When creating or updating `.qnt` specs for Actor, Executor, Stream, and similar subsystems, inspect these three Rust-specific abnormal transitions in addition to happy paths, and include relevant transitions, invariants, and negative controls:

1. Intermediate states between `pop` and completion (`in-flight` / `deferred callback`).
2. Unexecuted `Drop` after enqueue (discard via shutdown, cancel, or panic).
3. Callback reentrancy (re-entry).

When adding Rust-specific paths absent from upstream Pekko, note them explicitly in `.qnt` comments and the PR body per §3.

### Principle 3: Catching Category (4) Bugs Outside Quint and Lean

Handle category (4) bugs without adding external crate dependencies to core crates (do not add `loom` or similar):

- `Drop` under lock or hazardous reentrancy patterns: add a static rule in `tools/syn-check`.
- `unsafe` synchronization layers (such as `lock_cell`): cover with Miri checks.

- Source: Direct owner approval (2026-12-10 10:37 JST, #2254).

## 4.2. Internal Tooling and Checker Design Principles

Internal verification tools (`tools/xtask`, `tools/syn-check`, `tools/xtask/workflows-domain`) must stay shallow, deterministic, and low-maintenance so checker maintenance does not drown out production crate work:

- **Do not reimplement `rustc` on raw `syn` ASTs (`#1982`)**:
  - **Avoid**: emulating Rust name resolution, glob imports (`use foo::*`), macro expansion, `cfg`/`cfg_attr` evaluation, or cross-expression dataflow analysis on raw `syn` ASTs inside `tools/xtask` or `tools/syn-check` (as in `tools/xtask/xtask/src/trace_read*`).
  - **Preserve**: prefer runtime observation and structured evidence emitted by executed tests, or enforce a single rigid harness convention where any static check stays local and syntactic.
- **Enforce structural workflow invariants instead of whole-step text digests (`#1983`)**:
  - **Avoid**: adding new whole-step YAML SHA-256 text digests (as in `tools/xtask/workflows-domain/src/contract.rs`) or building full GitHub Actions expression/shell emulators in `tools/xtask/workflows-domain`.
  - **Preserve**: check structural invariants (required gates wired, `!cancelled()` / `always()` propagation, pinned action SHAs, no `pull_request_target` with `actions/checkout`) and keep workflow YAML thin by invoking fixed entry-point scripts or `xtask` commands.

## 4.5. Recording and Aggregating Formal-Verification Catches (N/M)

The authoritative definition, schema, and exclusion criteria live in [docs/design/formal-verification-catches.md](../design/formal-verification-catches.md).

- **Recording unit**: Record one file per catch under `ledger/formal-verification-catches/<id>.json` to avoid merge conflicts across parallel PRs (appending to a single file is prohibited). Never count intentional negative-control tests (`is_negative_control: true`), timeouts, runner outages, or pure syntax/formatting mistakes in either `N` or `M`.
- **When to record**: Add an entry with primary evidence (commit SHA, CI run/job URL, reproduction command, test name, etc.) whenever formal verification (`quint-test`, `quint-run`, `quint-verify`, `mbt`, `lean`) catches a real defect during development (`dev`), PR CI (`ci-pr`), or merge queue (`ci-merge-group`), and whenever a defect escapes post-merge (`post-merge`, `prevented_before_merge: false`).
- **Validation, aggregation, and candidate extraction commands**:
  - Schema check (wired into `scripts/check_fast_gates.sh`): `uv run python3 scripts/formal_verification_catches.py check`
  - Periodic/PR `N/M` summary: `uv run python3 scripts/formal_verification_catches.py report --format markdown` (`--format json` for scripts; `--since YYYY-MM-DD --until YYYY-MM-DD` for date ranges)
  - Extract candidates from failed CI runs: `uv run python3 scripts/formal_verification_catches.py extract-candidates --repo fraktor-io/fraktor-rs --limit 30 --format markdown`
  - Source: Direct owner directive (2026-12-09 09:15 JST, #2155).

## 5. License Headers and Upstream Attribution

- Add an `Apache-2.0` SPDX header to every new `crates/**/*.rs` file. For files referencing upstream Pekko sources, apply `uv run python3 tools/license-headers/license_headers.py --apply --kind pekko --source <upstream-path> <path>`; for original files without an upstream reference, add a row to `docs/design/original-apache.tsv` and apply `--kind original-apache <path>`. Without `--source`, `--kind pekko` refuses a file that shows no trace of Pekko (#4168). Never write expressions containing `MIT`.
- Never regenerate or append to `docs/design/issue-206-file-origin.tsv` per PR (take `main`'s version on conflict). Fast gates' `tools/license-headers/check_changed_origins.py` verifies origin attribution of modified `.rs` files against `base`.
- Never delete or alter upstream attribution headers.
- Before pushing, run `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`.
  - Source: Owner ruling and CI setup (2026-12-06, #1316, `AGENTS.md`).
