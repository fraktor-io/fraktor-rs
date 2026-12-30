# Bugbot Review Rules

Write all reviews in English. The authoritative repository rules live in `AGENTS.md` and `docs/guides/`.

## Language, Commits, and Documentation Convention

- Pull Request titles, bodies, headings, comments, and review thread replies must be 100% English.
- Commit messages must follow English Conventional Commits (`type(scope): subject`) with no AI signatures or `Co-Authored-By` trailers.
- Markdown documentation (`*.md`) must be written in English by default, with Japanese translations placed in `*.ja.md` counterparts.

## Apache Pekko v2.0.0 Compatibility

- Apply the next three rules in this strict order and never invert it: parity first, freedom only within parity, then the exception procedure.
- First (absolute prerequisite): require parity with Apache Pekko v2.0.0 in the public API, internal execution model, and implementation model. Public API parity alone is insufficient. Flag every divergence in the internal execution model or implementation model even when the public API matches, and require fixes even if the divergence improves performance or simplifies the implementation. Look for global actor or mailbox tables replacing per-actor ownership, kernel code bypassing synchronization ports with direct locks or `spin::Once`, and differences in actor hierarchy, dispatcher-to-executor handoff, scheduling, default executor behavior, supervision, stopping, or error handling.
- Second (freedom strictly within those bounds): only strictly within the bounds of preserving public API, internal execution model, and implementation model parity may implementations exercise freedom in idiomatic Rust details and optimizations. Never accept freedom, convenience, or performance as a reason to break parity.
- Third (exception procedure for unavoidable constraints): accept a divergence only when an equivalent implementation truly cannot be achieved because of Scala/JVM-specific mechanisms (for example reflection, garbage collection, or JVM-specific thread APIs) or unavoidable Rust or `no_std` platform constraints. Require explicit owner approval, a record in `docs/pekko-differences/` giving the constraint, rationale, and removal conditions, and a `CAUTION` note with the reason and the approval citation `(YYYY-MM-DD, #<issue>)` in the relevant `.qnt` API contract spec (`// spec-kind: interface`).
- Verify all of this, including semantics and edge cases, against the Apache Pekko `v2.0.0` implementation source. Cite verified upstream file paths and line numbers in findings and request citations if the pull request lacks them.

## Classic Core Runtime and Thin `*-typed` Layer

- The non-typed crate groups that Pekko calls "classic" (`crates/actor`, `crates/actor-testkit`, `crates/stream`, `crates/persistence`, `crates/cluster`, `crates/cluster-sharding`) are NOT legacy, deprecated, or slated for removal. They are the core runtime and kernel foundation of fraktor-rs and own the execution model and the runtime engines, as in Apache Pekko v2.0.0. Never suggest moving their logic to `*-typed` because Classic is "old".
- The `*-typed` groups (`actor-typed`, `actor-testkit-typed`, `stream-typed`, `persistence-typed`, `cluster-typed`, `cluster-sharding-typed`) are a thin type-safe layer on top. They must delegate core execution to their Classic counterparts.
- ALLOWED, do not flag: typed-specific logic, such as `Behavior<T>` and its interpreter (`Behavior.interpretMessage` / `interpretSignal`), `Signal`, `ActorAdapter`, `Receptionist`, the `Effect` DSL of `EventSourcedBehavior` / `DurableStateBehavior`, and `BehaviorTestKit`. Typed types that resemble a Classic one (the typed `Extensions` registry, typed supervision with `RestartSupervisor`, the typed `TestKitSettings`) are also allowed as long as they call Classic for the shared machinery listed next.
- FORBIDDEN, flag as P1 / blocking: a change under `crates/*-typed/**` that duplicates or reimplements a core-runtime primitive that belongs in the sibling non-typed `crates/<group>/`, instead of placing it there and delegating thinly. Compare with the sibling crates in this repository and look for these patterns:
  - runtime engines and stream stages (executor, mailbox, `ActorRefSinkStage`), and actor, store, or extension registries (`ActorRefProvider` resolution, Classic `ExtensionRegistry`, `DurableStateStoreRegistry`);
  - copies of Classic settings structs, or Classic configuration fields that no typed code reads;
  - retry/backoff math or pseudorandom number helpers;
  - second definitions of shared error or value types (`StatusReply`, `RecoveryTimedOutError`, `DurableStateRevision`);
  - raw locks (`spin::Mutex`) that duplicate Classic lock or registry infrastructure;
  - copies of shared testkit primitives (`scrub_actor_system_name`, `awaitCond` / `SystemDriver`, the `TestTimeFactor` / `dilated` calculation, `printTree` / bounded shutdown);
  - a workaround in `*-typed` for a capability that Classic lacks. Ask the author to implement it in Classic first.
- Preserve typed APIs that only convert types and call Classic, as `ActorSink.actorRef` calls `Sink.actorRef(ref.toClassic, ...)` (`stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSink.scala:44`).
- Citation consistency, flag as P1 / blocking: an Apache Pekko v2.0.0 source citation in the pull request description or a code comment that contradicts the crate that holds the implementation, for example code in `crates/persistence-typed/**` that cites `persistence/src/main/...` (Classic) rather than `persistence-typed/src/main/...` as the place where the implemented type is defined. A Classic citation for code that only delegates to Classic is consistent.
- Make both checks from this repository and the pull request alone. This rule does not need access to the Pekko repository: authors and independent local audits verify against the Pekko source tree.

## Quint Specs

- For every new or changed `.qnt` file under `crates/`, ask the review questions for its kind (its `// spec-kind:` line) in `docs/guides/testing-and-verification.md` §3, "Review Questions for a Quint Spec".

## Clean-Room and GPL / OpenJDK Prohibition

Criteria: `docs/guides/porting-and-design.md` §9 and `docs/guides/coding-rules.md`.

- Flag as an "origin-check candidate" any sign that GPL, LGPL, or AGPL code (including OpenJDK under GPLv2 + Classpath Exception) was copied, or that Java source code was translated line-by-line preserving line order, variable names, or branch structure. Do not state infringement as a certainty; ask the author to cite Apache Pekko v2.0.0 (`file:line`), a reference that an exception in `docs/guides/porting-and-design.md` §9 permits for that crate, or public API documentation as the origin.
- Watch for these four indicators:
  1. JDK class names, method names, or internal field names absent from Apache Pekko v2.0.0 used directly as Rust type, function, or field names.
  2. Comments that read like translations of non-Pekko JDK implementation comments.
  3. `@author` tags, Oracle or Sun Microsystems copyright lines, or GPL / Classpath Exception license text.
  4. Comments citing JDK `.java` source paths or URLs.
- Do not flag JDK public API names called by Apache Pekko v2.0.0 when the upstream `file:line` citation is provided.
- In diffs that add dependencies or bump versions, inspect new direct and transitive entries in `Cargo.lock` and `package-lock.json` and flag any dependency licensed exclusively under GPL, LGPL, or AGPL (without an approved `OR` alternative). Allowed Cargo SPDX licenses are strictly the 6 licenses in `deny.toml` (`Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0`, `MPL-2.0`).
- Do not flag dual/multi-licensed expressions offering an approved license (such as `MIT OR Apache-2.0 OR LGPL-2.1-or-later`) or unmodified `MPL-2.0` dependencies. Flag any `MPL-2.0` dependency modified via `patches/` (`patch-package`) or Cargo `[patch]`.
