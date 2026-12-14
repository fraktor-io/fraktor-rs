# Decision: Prioritize Pekko Semantics Over Performance

English | [日本語](pekko-semantics-first.ja.md)

Status: **accepted (2026-11-26, owner decision and approval)**.

## Decision

Prioritize Apache Pekko semantics over performance.

- Semantics means the behavior promised to users by Pekko's tests and documentation; internal structure is free to differ.
- Narrowing nondeterminism within the range permitted by Pekko's tests and documentation is not a divergence (for example, invariant I6: sending post-close arrivals to dead letters without dropping them). Adding user-observable promises (documenting them or guaranteeing them in public API types) is a divergence. Accidental strength arising from a different thread model or mailbox structure (such as synchronous global ordering in a single-threaded executor) is a structural divergence rather than intentional narrowing and must be fixed. (I6 is an invariant in #234's design doc `docs/design/issue-234-multithread-executor.md`.)
- Distinguishing structural divergence from narrowing: strength that arises accidentally from internals and that users could unknowingly rely on is a divergence; an intentional choice within the allowed envelope is not.
- Never accept proposals that weaken or alter semantics for speed.
- Port anything representable in Rust faithfully without asking, even JVM or Scala quirks. Escalate only when Rust cannot reproduce the same behavior and a case must be excluded or weakened (owner, 2026-11-26).

The second bullet above (narrowing within permitted bounds, adding promises, and structural divergence) refines the initial wording ("stronger guarantees than Pekko are also semantic divergences") and was reported to the owner on 2026-11-26. Do not document narrowed behavior as a user-facing guarantee in public API docs (including I6 in #234).

## Before Escalating a New Mapping (Design and Review Procedure)

Before asking the owner how to map a Scala or Java construct, check the correspondence table (`docs/decisions/scala-java-to-rust-correspondence.md`) and precedents in `docs/goals`. If a matching decision exists, follow it without escalating. Escalate only when no precedent exists. Precedents govern how to map constructs; they do not authorize case exclusions or `not_built` classifications—any exclusion or weakening still requires case-by-case approval.

This escalation threshold is recorded in the correspondence table: reproduce faithfully without asking whenever representable in Rust; ask only when dropping or weakening behavior.

## Owner Rationale

Even if slower right now, prioritize semantics and match Pekko's thread model. This principle applies across the entire port, not just the thread model, because failing to guarantee semantics risks undermining the port as a whole.

## Scope

Applies to all porting work, not only the thread model ([Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234)).

## Consequences

- Measure and report performance, but never block work on performance alone. Only correctness criteria (ported specs, existing tests, Quint invariants, and decision-doc correctness conditions) block progress.
  - First applications: §7.5 of `docs/design/issue-234-multithread-executor.md` and Condition 5 of the revision in `docs/decisions/ownership-model-arc-overhead.md`.
- Optimizations are welcome strictly within the boundary of unchanged semantics (see §3.8 of #234's design doc for examples).
- A one-line summary in `docs/guides/porting-rules.md` is added in a separate PR.
