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
