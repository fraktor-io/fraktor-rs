# Porting, Design, and Type Mapping from Apache Pekko v2.0.0

English | [日本語](porting-and-design.ja.md)

This guide defines the porting principles, type mappings, module design rules, and pre-work checks for porting Apache Pekko v2.0.0 to `fraktor-rs`.
For the foundational semantics-first rule and ownership model summary, see [porting-rules.md](porting-rules.md).

## 1. Referencing Upstream Sources

- The upstream reference is Apache Pekko **v2.0.0**. Because a local Pekko checkout may point to another version (such as `v1.7.1`), always inspect v2.0.0 contents and line numbers with `git -C <pekko-repo> show v2.0.0:<path>`. Never cite line numbers from another version as v2.0.0.
  - Source: Development log (2026-11-27, preventing mix-ups with a `v1.7.1` working tree).
- Static reading can diverge from runtime behavior; when in doubt, run upstream Pekko and measure the actual behavior.
  - Source: Owner principle and development log (2026-12-06).

## 2. Pekko Compatibility and Extensions (`extends Pekko`)

- Keep default observable behavior identical to Apache Pekko v2.0.0. Never propose options that alter default behavior in design choices or approval proposals (including rewrites, added checks, test exclusions, and performance optimizations).
- Extensions that preserve compatibility (new APIs, opt-in configuration, optional helpers) and compatible adjustments are allowed.
- For every design option, include a one-line statement of its impact on Pekko compatibility backed by an upstream `file:line` citation or upstream runtime observation. For extension proposals, document why default behavior remains identical to upstream and why users who do not opt in see no change.
- When Rust or `no_std` constraints make default compatibility impossible, present the constraint and alternatives for owner approval. Record an entry as an "environment difference" only within the owner-approved scope, citing both the upstream location and the approval record. See [Recording Differences](../pekko-differences/README.md).
  - Source: Owner (2026-12-06).

## 3. Mapping Failure, `null`, and Exceptions to Rust Types

### 3.1 Scala / Java to Rust Type Mapping

- `Either[L, R]` -> `Result<R, L>` (sides swap; `Left` maps to `Err`)
- `Try[T]` -> `Result<T, E>`
- Failed `Future[T]` -> `Err` of the completion `Result`
- `Option[T]` -> `Option<T>`
- Nullable values -> `Option<T>`
  - Source: Owner (2026-12-06).

### 3.2 Nullable Types and `null` Checks

- Always represent values that can be `null` upstream (parameters, return values, fields) as `Option<T>` in Rust. Never substitute sentinel values, empty strings, or defaults. If existing code uses a substitute, fix it or open an issue.
  - Source: Owner (2026-12-06).
- Do not exclude upstream `null` handling (passing, returning, or rejecting `null`) as JVM-specific. Map `null` to `Option::None` and port tests verifying the same behavior for `None` (rejection, empty handling, or default value).
  - Source: Owner (2026-12-06).

### 3.3 Mapping Exceptions to Types, `Result`, or `panic!`

Choose the Rust form by the cause of the failure and the place where it is raised, never by the name of the upstream exception class.

| Layer | Failure | Rust form |
|---|---|---|
| 1 | A precondition that the compiler can check | A type (`NonZero*`, a validated domain value type) or `const { assert!(...) }` |
| 2 | Invalid input, invalid runtime state, or a protocol violation, including the equivalents of `IllegalArgumentException`, `IllegalStateException`, and `require` failures | `Result::Err`, always |
| 3 | A broken internal invariant of fraktor itself, which is a bug in fraktor | `panic!`, `assert!`, or `debug_assert!` |

**Layer 1: preconditions that the compiler can check**

- Make the invalid value unrepresentable first. Take a `NonZeroUsize` instead of checking `size > 0` at run time, and check a relation between constants or type layouts with `const { assert!(...) }`.

**Layer 2: failures inside the contract**

- Always return `Result::Err`. Never downgrade such a failure to `panic!` or `assert!`, even when only a mistake of the caller can cause it.
- **Public APIs, configuration, and construction** (such as `BufferFactory`, `MergeHub`, `ThrottleStage`, and `FlushOnShutdown`): return `Result<_, DomainError>` for every check that a type cannot replace. An actor can call a builder from `receive` or `Behaviors.setup`. A `no_std` host cannot catch a panic there, so the panic would stop the whole device instead of one actor.
- **Actor runs**: return `Err(ActorError)` that holds the typed failure value. A Classic `Restart` decision, a Typed `on_failure`, and `ChildFailed` then see the same kind of failure as in Pekko.
- **Stream stage callbacks**: call `fail_stage(StreamError)` with a typed error, or return the `StreamError` where the callback returns a `Result`.
- `Future` failures, `Either::Left`, and synchronous exceptions caused by external state belong here too. For example, the `IllegalStateException` from `scheduleOnce` on a shut-down scheduler maps to `ScheduleError::SchedulerShutDown`.

**Layer 3: defects outside the contract**

- Use `panic!`, `assert!`, or `debug_assert!` only when all three conditions hold:
  1. The failure is a violation of an internal invariant of fraktor, and the code cannot recover from it.
  2. No external input, valid or invalid, can reach it.
  3. It never corrupts state silently: the check stops the code before the broken state is used.
- `debug_assert!` is absent from release builds. Use it only when a release build also stays memory-safe and well-defined without the check, and a test, a loom model, or an MBT replay checks the same condition.
- Do not use `unreachable!`; the workspace sets `clippy::unreachable = "deny"`. Change the type so that the branch disappears, or use `panic!` with a message that names the broken invariant.

**Patterns to follow and to avoid**

| Avoid | Follow |
|---|---|
| `assert!(size > 0)` in a public constructor | A `NonZeroUsize` parameter, or `Err` with a domain error |
| `StreamError::from_message("IllegalArgumentException: ...")` | `StreamError::from_error(error)` with a typed domain error |
| `ExtensionError::new("IllegalArgumentException", ...)` | A variant of a domain error `enum` |
| `panic!` on a protocol violation in `receive` or in a behavior | `Err(ActorError::custom(error))`, or `?` on a typed error |
| `panic!` in a stage callback | `cx.fail_stage(StreamError::from_error(error))` |

**Tests and typed message adapters**

- Do not exclude upstream "throws exception" cases as JVM-specific. Port them as tests that match the `Err` value, or document why the type system makes the state unrepresentable (such as `Option` or unsigned integers). Do not port an `IllegalArgumentException`, `IllegalStateException`, or `require` case as `#[should_panic]`.
- The `no_std` execution host cannot catch a typed message adapter's panic, so it cannot send `MessageAdaptionFailure` for that panic.
  To let supervision handle a recoverable conversion failure, return a message that represents the failure and have the behavior return `Err`.
  - Source: Owner (2026-12-06, 2026-12-07 on #1646; replaced by the three layers on 2026-12-26, #3040).

### 3.4 `Option` and `Result` at Public API Boundaries

- Ensure `Option` and `Result` signatures across public API boundaries match upstream nullability and failure-reporting semantics.
  - Source: Owner (2026-12-06).

### 3.5 Additional Scala / Java Precedents

- **Unbounded durations (`Duration.Inf`, `MinusInf`, `Undefined`)**: Do not build a generic infinite-duration algebra type; express unbounded states with context-specific types (such as `Option<Duration>` or dedicated enums like `AskDeadline` and `PrettyDurationInput`).
- **Call-by-name and reflection**: Map call-by-name parameters to lazy `FnOnce() -> A` closures. Map `classOf[...]` and reflective constructor or extension lookups to typed closures (`Props::new`) or `TypeId` keys; format JVM class names (`getClass` / `Class.toString`) as `"class "` followed by `core::any::type_name::<T>()`.
- **Sentinel returns and object identity**: Map `-1` "not found" returns to `Option::None`, `AtomicBoolean` + monitor locks to `core::sync::atomic::AtomicBool` + `spin::Mutex<()>`, and `Throwable` identity (`assertSame`) to `Arc::ptr_eq` on `Arc<dyn Any + Send + Sync>`.
- When porting a Pekko supervision decider, return `Directive::Escalate` for causes the partial function leaves unmatched.
  A Rust `Decider` must return a directive for every `FailureCause`.

## 4. Criteria for Excluding Java / Scala-Specific Cases

- Port anything representable in Rust faithfully without asking, even when it is a JVM or Scala quirk.
  - Source: Owner (2026-11-26, owner approval; see [Porting Discipline](porting-rules.md#porting-discipline)).
- When requesting or recording an exclusion for a Java/Scala-specific case, explicitly state all three items per case:
  1. The goal the case protects (the behavior promised to users).
  2. How Rust achieves that goal (unrepresentable in types, covered by another test, etc., with file and line evidence).
  3. An alternative test (such as a `compile_fail` test) if any gap remains.
- If item (3) is required and no alternative exists, do not exclude the case.
  - Source: Owner (2026-12-06).
- Obtain owner approval per case before recording exclusions in the ledger. See [Ledger Exclusion Rules](porting-rules.md#ledger-and-goal-tracking).

## 5. Receiver Shape for State Transitions

- `&mut self` is the target receiver shape for value-object state transitions, but an immutable `&self` style returning a new value (ported directly from Scala) is acceptable.
- Never alter behavior just to change receiver shape during extraction or porting PRs. Optimize toward idiomatic Rust in a separate task after landing.
  - Source: Owner (2026-12-07).

## 6. Module Structure, Naming, Boundaries, and Structural Rules

- **Low coupling, high cohesion**: Follow Apache Pekko v2.0.0's package layout and group Rust files into responsibility-focused modules. Keep inter-module dependencies minimal and unidirectional.
  - Source: Owner (2026-12-04).
- **File and directory names**: Even when mirroring Pekko names, keep Rust module file and directory names lowercase `snake_case` (for example, `logging/`, not `Logging/`).
  - Source: Owner (2026-12-05, feedback on `kernel/actor/Logging/`).
- **Error type names**: End the name of every Rust error type with `Error`. Do not define a new type with a Scala-style `*Exception` name.
  - When porting a Pekko exception, replace the suffix: `DeathPactException` becomes `DeathPactError`.
  - Leave no compatibility shim or type alias under a `*Exception` name (#3038).
  - `syn-check` `exception-type-name` rejects every such definition in `crates/*/src/**`.
  - Keep Pekko's class name in the texts and names that users or the wire see: published cause names, serialization manifests, and messages such as the one that names `AskTimeoutException`.
  - Source: Owner (2026-12-26, #3038).
- **One type per file, re-exports, and `syn-check`**:
  - See [Rule-to-Enforcement Mapping](../../AGENTS.md#rule-to-enforcement-mapping) and [syn-check definitions](../../tools/syn-check/README.md) for structural checks.
  - Re-exports form the user-facing surface; internal crate code, tests, and `tools` must import directly from the defining crate path. Only a direct parent wiring a leaf module via `mod x; pub use x::X;` is allowed (#1045).
  - `syn-check` has no suppression mechanism (#1044). Comments such as `// syn-check: allow(...)` are themselves violations; fix the structure instead.
  - When relocating modules, update callers to the new defining path in the same PR. Do not leave compatibility `pub use` re-exports or forwarding shims for old paths.
  - Source: Owner (2026-12-04, 2026-12-05; #1044, #1045).
- **Port & Adaptor and crate layout**:
  - The actor layer enforces strict boundaries across `fraktor-actor-port` (`no_std`), `fraktor-actor-domain` (`no_std`, pure domain model with zero external or workspace dependencies), `fraktor-actor-kernel` (`no_std`, workspace deps limited to `port` and `kernel-domain`), `fraktor-actor-adaptor-std` and `fraktor-actor-adaptor-tokio` (workspace deps limited to `port` only), and the user-facing bundle `fraktor-actor`. Adaptors neither know nor drive the kernel.
  - The typed layer splits into `fraktor-actor-typed-kernel` (`no_std`, workspace deps: `port`, `kernel`, `typed-domain`, `kernel-domain`) and `fraktor-testkit-typed` (`std`). Classic test infrastructure lives in `fraktor-testkit` (`std`), which `fraktor-testkit-typed` may depend on.
  - `typed` and `testkit-typed` import public value objects in `fraktor_actor_domain::actor` from their defining crate (#2163, owner ruling). Only the kernel side uses decisions that are internal to the kernel. In addition to Cargo dependency checks, `tools/actor-architecture` verifies source import targets. The bundle crate never depends directly on `kernel-domain`, including in dev-dependencies.
  - The allowlist (`ALLOWED`) in `scripts/check_crate_dependencies.py` governs workspace-internal (`fraktor-*` / path) dependency directions; external crates are checked separately via the zero-dependency rule on `fraktor-actor-domain` and the logging-facade prohibition on `port` and `kernel`.
  - Place every crate exactly two levels below `crates/`, at `crates/<group>/<role>/Cargo.toml`. `crates/<group>/bundle` holds `fraktor-<group>`, and every other `crates/<group>/<role>` holds `fraktor-<group>-<role>`. The testkit names above keep their paths `crates/actor-testkit/bundle` and `crates/actor-testkit-typed/bundle`. `crates/stream-typed/kernel` keeps the name `fraktor-stream-typed` until #3426 renames it. No crate of `crates/stream/` or `crates/stream-testkit/` depends on one of `crates/stream-typed/`. The roles are a closed list: `domain` (the pure domain crate), `kernel`, `port`, `bundle` and `adaptor-<name>`. Neither the group nor `<name>` may end in a role, because `crates/actor/typed-kernel` and `crates/actor-typed/kernel` would otherwise ask for the same package name. A typed API, a testkit and a query module are groups of their own (`crates/actor-typed`, `crates/stream-testkit`, `crates/persistence-query`), not roles. `scripts/check_crate_packaging.py` checks this.
  - Define OS- or runtime-dependent capabilities as traits in `port` and implement them in `adaptor`. For example, the kernel obtains randomness through `port` rather than substituting fixed constants for unsupported environments.
  - Source: Owner (2026-12-04, 2026-12-05; #931, `docs/design/issue-931-crate-split.md`, `docs/design/actor-typed-plan.md`).
- **Domain object placement** (every crate group, #3844): Place pure domain primitives, entities, value objects with invariants, and pure decision logic in `crates/<group>/domain`, and let the types hold the invariants and the decisions. The rule applies to `actor`, `actor-typed`, `stream`, `remote`, `persistence`, `persistence-typed`, `edge`, `cluster`, `cluster-sharding`, `distributed-data`, and `coordination`. A type stays in the kernel when it needs shared mutable state, interior mutability, trait objects, a port for the clock, random numbers, or I/O, or a handle of an actor or an execution host. Start migrations with domain primitives. Obtain owner approval before introducing a new domain service. Add Lean 4 proofs in the same PR as any added or moved domain object. See [Lean 4 Scope](lean-aeneas.md#1-role-and-scope).
  1. **Move the whole type**: A public value object with an invariant or a decision moves whole into `crates/<group>/domain`. Callers import it from the path of the defining domain crate. The same PR deletes the kernel duplicate and the methods that only convert between the two types. Leave no re-export from another crate and no shim.
  2. **Move simple values with their decisions**: A value object without an invariant or a decision of its own moves only together with a related type that has one. Never add a vacuous theorem to justify a move.
  3. **`alloc` is permitted**: Every `crates/*/domain` crate may use `alloc` (`String`, `Vec`, `BTreeMap`), including `remote`, `persistence`, and `edge`. The crates stay `no_std`.
  4. **Pure decision functions**: A pure decision function may live in `crates/*/domain`. Its Lean 4 proofs cover the full input domain, and their statements do not repeat the implementation.
  5. **`Arc` only for immutable sharing**: Every `crates/*/domain` crate may use the standard `alloc::sync::Arc`, strictly to share immutable structure, such as the parent nodes of a path. Interior mutability (`Cell`, `RefCell`, `Mutex`, `RwLock`, atomics) and `Weak` remain prohibited there. The baseline of the workspace is a `no_std` target with `target_has_atomic = "ptr"`, such as `thumbv7em-none-eabihf`.
  - `scripts/check_lean_kernel_targets.py` rejects a new Lean target whose Rust source is in `crates/*/kernel`. The review question for a new kernel type is in [Porting Rules](porting-rules.md#new-kernel-types).
  - Source: Owner decisions recorded in #3844.
- **External crate dependencies**: Do not add dependencies when existing types and the standard library suffice. Never add `parking_lot`. Prefer `LockCell` in `fraktor-actor-port` or `std::sync` in `std` adaptors.
- **No test-only code or bypass hooks in production crates**:
  - Never add test-only execution paths or bypasses to production crates (`kernel`, `port`, `adaptor`, `testkit`). Never add public APIs read only by tests, test-only Cargo features, or type parameters solely for pausing mid-execution.
  - Place test implementations in separate test files; keep `#[cfg(test)]` in production files strictly to module declarations referencing those test files. Perform substitution and observation inside test files or through production ports. See [Rust Coding Rules](coding-rules.md) and [PR #1022](https://github.com/fraktor-io/fraktor-rs/pull/1022).
  - For concurrent primitives that cannot be paused mid-operation without altering production code, see [Matching Concurrency at Observable Boundaries](testing-and-verification.md#matching-concurrency-at-observable-boundaries).
- **Synchronization primitives in `lib` unit tests**:
  - When unit tests inside `lib` (such as `*_mbt_test.rs` in `fraktor-actor`) need a mutex, use `spin::Mutex` rather than `std::sync::Mutex`, which triggers `syn-check` `cfg-std-forbid`.
  - Source: Development log (2026-12-04, #718, #843).
- **Embedded (`thumbv7em` / `embassy`) verification scope**:
  - Until embedded hardware CI is in place, verify what is checkable on macOS (`std` tests plus `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`); do not treat physical hardware runs as a blocker.
  - Source: Owner (2026-11-30, #263 and related).

## 7. Pre-Work Scoping Checklist

Before writing code, audit these three areas and record the findings in the PR's blast-radius section:

1. **Full upstream Spec case inventory**: List every case in the relevant Pekko v2.0.0 Spec and decide which are already ported vs. ported in this PR (port upstream tests RED before implementing).
2. **Sibling paths sharing the same root or shape**: List callers of the same function, sibling lock/reentrancy/shutdown paths, and sibling APIs, deciding upfront which belong in this PR vs. separate issues.
3. **CI, workflow, and operational impact**: For CI or script changes, estimate trigger conditions, hourly run rate, interactions with other workflows, merge queue impact, and bot behavior.

- Source: Owner (2026-12-06).

## 8. Managing `docs/pekko-differences/`

The four rules at the top of [docs/pekko-differences/README.md](../pekko-differences/README.md) are authoritative.

- Record a difference in structure as well, even when no user can observe it, if it does one of the following:
  - adds a point that several actors or the whole system share, such as a lock, a queue, or a table;
  - runs something at another time or in another order, because of a structure that Pekko does not have or has elsewhere;
  - changes where a failure or a message to a closed mailbox goes;
  - replaces an actor with another mechanism, or the reverse;
  - moves the owner of a state;
  - replaces a message with a direct write, or the reverse.

  Write the entry in the [file format](../pekko-differences/README.md#file-format). If the difference is planned to go away, it is `Temporary` and `open`, with the issue that removes it. If it stays, the entry gives the reason and the condition under which that reason ends, and `category` gives the owner's approval with its date. Without that approval, the last rule of this section applies.

  An internal structure is not a feature that a node tests, so its entry does not keep a node from being green unless a case observes the difference.

  This applies to new and changed code, and to existing code when someone finds such a difference. Existing code needs no sweep.

  Source: follows from the owner's decision to keep Pekko's execution model and semantics (2026-12-23).
- Any PR adding a temporary entry in `docs/pekko-differences/<issue>-<slug>.yaml` must specify the path back to upstream parity (either within the same PR or via an immediate follow-up issue number) in both the PR body and the YAML file. Never add a temporary divergence without a remediation path.
- Resolving temporary divergences carries the same priority as bug fixes and takes precedence over new porting work.
- Once behavior matches upstream, delete the corresponding `docs/pekko-differences/<file>.yaml` in the same PR without leaving `status: closed` (Git preserves history; see `AGENTS.md`).
- Never label a difference that Rust can faithfully reproduce as "pending approval" or "permitted difference"; record it as diverging from upstream with the fixing issue `#N` and upstream line citation, and converge to upstream behavior.
  - Source: Owner (2026-11-28, 2026-12-07).
- Whatever cannot follow Pekko goes to the owner before it is built. Two questions have an answer already:
  - A mechanism that only the JVM has, such as reflection, may be translated for Rust.
  - That `no_std` cannot catch a panic is no general reason for a difference. Where Pekko catches a failure of user code and goes on, that code returns a `Result` (#2750).
  - Source: Owner (2026-12-24).

## 9. Clean-Room Policy: No GPL-Family Code or Dependencies

- **Permitted reference sources** are strictly limited to Apache Pekko v2.0.0 (Apache-2.0, derived from Apache-2.0 Akka 2.6.x) sources, specs, docs, and observable public behavior, plus the Rust standard library and public API documentation of dependencies. Together with the two exceptions below, for Lightbend `config` v1.4.9 (#974, Apache-2.0) and Apache Pekko Management v2.0.0 (#884, Apache-2.0), these are the only permitted upstream references. Pekko v2.0.0 `LICENSE` and `NOTICE` contain no GPL-family third-party code (verified on 2026-12-13 via `git -C <pekko-repo> show v2.0.0:LICENSE` and `NOTICE`).
- **Config family exception (#974)**: For the `fraktor-config-*` crates only, Lightbend `config` v1.4.9 (Apache-2.0) `HOCON.md`, `README.md`, and the test suite under `config/src/test` are also permitted references, because Pekko v2.0.0 depends on that version. Reading anything under `config/src/main` is prohibited, and no upstream test body or test vector is copied; tests are written fresh from the behavior each upstream case names. The owner approved this exception on 2026-12-18. See [Config architecture](../design/config-hocon-architecture.md#11-policy-and-licensing).
- **Cluster management exception (#884)**: For the design and implementation of the `fraktor-cluster-management-*` and `fraktor-discovery-adaptor-kubernetes` crates only, the documentation, source code, and tests of Apache Pekko Management v2.0.0 (Apache-2.0, commit `6835c9e7f3ca43d4929e13ab80f098fdf8ebdb4a`) are also permitted references, because Pekko v2.0.0 leaves cluster bootstrap, HTTP endpoints for cluster operation, and Kubernetes integration to that separate project. No other crate may use it as a reference, which also leaves out its `lease-kubernetes` module, and the exception does not extend to Pekko HTTP or other projects it depends on. The rules for Pekko sources apply here too: do not translate Java or Scala code verbatim, and keep the license headers of adapted code. The first change that adds code adapted from Pekko Management also reproduces its `NOTICE` in the repository's `NOTICE` (Apache-2.0, section 4(d)). Pekko Management v2.0.0 `LICENSE` and `NOTICE` contain no GPL-family third-party code (verified on 2026-12-23 via `git -C <pekko-management-repo> show v2.0.0:LICENSE` and `NOTICE`). The owner approved this exception on 2026-12-23.
- Implementers must not read JDK, GPL-family, or BSL-licensed implementation sources; ground all work strictly in the sources above.
- **Prohibited code (GPL-family)**: Never copy or port code licensed under GPL, LGPL, or AGPL, including OpenJDK sources (GPLv2 with Classpath Exception). The Classpath Exception permits linking against the JDK; it does not permit copying JDK source code. Prohibited practices include:
  1. Copying statements or comments verbatim.
  2. Translating Java, Scala, or other code into Rust while preserving line order, variable names, or branch structure (verbatim translation).
  3. Indirectly importing copied implementations through design notes or diffs.
- **Prohibited code (BSL and post-2.6 Akka)**: Reading, referencing, translating (verbatim or non-verbatim), adapting, copying, or depending on Business Source License (BSL 1.1 / BSL-only) code or artifacts — unless the dependency is dual-licensed under an approved SPDX `OR` option per **Dependencies** below — is strictly prohibited. Specifically, this prohibits all post-2.6 Lightbend Akka releases and add-ons — including Akka 2.7+, Akka Edge, and BSL-licensed Akka Projections releases — as well as their source repositories, diffs, or verbatim/non-verbatim translations. High-level architectural concepts (such as hub-and-spoke edge topologies, intermittent-connectivity buffering, or cloud-to-edge projection patterns) may be discussed and designed independently from first principles, provided no BSL source or post-2.6 Akka implementation is consulted and all implementations are 100% clean-room original Apache-2.0 Rust code.
- Public JDK API names (class names and method names) explicitly called or named by Pekko v2.0.0 may be used when backed by an upstream `file:line` citation.
- **Review indicators**: Flag any of the following in implementation/test code, design artifacts, or origin citations (not repository policy or licensing documentation stating this clean-room rule) as an "origin-check candidate" without presuming guilt; ask the author to cite Pekko v2.0.0 `file:line`, a reference that an exception above permits for that crate, or public API docs. Close the comment only after the permitted origin is verified and any prohibited source references, citations, headers, or notices (items 3–6) are removed:
  1. Type, function, or field names matching JDK internal class/method/field names absent from Pekko v2.0.0.
  2. Comments resembling translations of JDK implementation comments (e.g., explaining internal steps using Java type or field names absent from Pekko).
  3. `@author` lines, Oracle or Sun Microsystems copyright notices, or GPL / Classpath Exception wording.
  4. Comments, commit messages, or PR descriptions citing JDK `.java` source paths or URLs.
  5. `com.lightbend.akka` package or namespace identifiers, `Business Source License` / `BSL 1.1` headers or license wording embedded in suspected source-derived material (excluding policy and licensing docs), or post-2.6 Lightbend Akka copyright notices.
  6. Comments, design docs, commit messages, or PR descriptions citing Akka 2.7+, Akka Edge, or BSL-licensed Akka Projections source paths, URLs, or post-2.6 Akka-only APIs absent from Apache Pekko v2.0.0.
- If copying is confirmed, do not merge the diff; notify the owner. Reimplementation must be performed from public specs and observable behavior by someone who has not viewed the copied code.
- **Dependencies**: Never add a Cargo crate or npm package licensed exclusively under GPL, LGPL, AGPL, or BSL (such as `BSL-1.1` / Business Source License) — i.e., not dual-licensed under one of the approved SPDX licenses in `deny.toml`. Dual-licensed expressions with an approved `OR` option (such as `MIT OR Apache-2.0 OR LGPL-2.1-or-later`, or `Apache-2.0 OR BSL-1.1` where we elect the approved license) are permitted. In any PR adding dependencies or bumping versions, verify the `license` field on crates.io or npm for every newly introduced version (including transitive dependencies) in the `Cargo.lock` / `package-lock.json` diff and document it in the PR body, because version bumps can change licenses or pull in GPL or BSL transitive dependencies. `MPL-2.0` is file-level copyleft and is permitted when used unmodified; modifying an `MPL-2.0` dependency via `patches/` (`patch-package`) or Cargo `[patch]` requires owner approval beforehand. Rust dependency licenses are mechanically checked via `deny.toml` (`licenses.allow`, excluding GPL/LGPL/AGPL and BSL, plus one crate-scoped exception: `libfuzzer-sys` may also carry `NCSA` because it bundles LLVM libFuzzer and links only into the standalone `fuzz/` workspace, #983) and `cargo deny check licenses` (`scripts/check_cargo_deny_licenses.py`, `scripts/check_pr.sh`, and CI `fast-gates`) across every tracked `Cargo.lock` (#2675). npm dependencies and patch modifications are verified in review.
  - Source: Owner (2026-12-13, 2026-12-20, 2026-12-23).
