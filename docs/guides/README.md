# Developer Guides (`docs/guides/`)

English | [日本語](README.ja.md)

Development in `fraktor-rs` follows [AGENTS.md](../../AGENTS.md). See the guides below for detailed procedures and verification rules.

## Guide Index

| File | Scope |
|---|---|
| [coding-rules.md](coding-rules.md) ([日本語](coding-rules.ja.md)) | Rust structural rules (`tools/syn-check`), Port & Adaptor boundaries, production hygiene, rich domain model & domain primitives, GPL / OpenJDK prohibition |
| [porting-rules.md](porting-rules.md) ([日本語](porting-rules.ja.md)) | Apache Pekko v2.0.0 porting discipline, ledger & goal tracking, ownership model, spec porting standards, 4-point equivalence review criteria |
| [porting-and-design.md](porting-and-design.md) | Apache Pekko v2.0.0 porting principles, compatibility & extensions (`extends Pekko`), error/`null` type mapping, Java/Scala exclusion criteria, receiver shapes, module design, pre-work scoping, `docs/pekko-differences/` policy, GPL/OpenJDK clean-room criteria |
| [testing-and-verification.md](testing-and-verification.md) | Upstream spec porting and `#[ignore]` policy, ledger counting, Quint & MBT 1:1 rules and acceptance criteria, bug shift-left workflow, license headers and attribution |
| [lean-aeneas.md](lean-aeneas.md) | Lean 4 / Aeneas scope, Quint-as-master theorem authoring, extraction and proof conventions, time budgets, and local resource protection |
| [github-workflow.md](github-workflow.md) | Issue templates, labels & milestones, PR language & creation rules, review handling & thread resolution, CI/branch CI/API limits, merge queue & auto-merge, local checks & workspace hygiene |
| [enforcement.md](enforcement.md) | Pre-PR verification scope, execution paths, and required tools |

## Updating Developer Guides

When a new rule is decided, update the relevant guide with concrete commands and decision boundaries. In review guidelines, specify concrete code patterns to avoid (such as convenience re-exports preserving old paths) and concrete structures to preserve (such as ownership/borrowing and `port` / `kernel` / `kernel-domain` / `adaptor` boundaries).

Replace outdated descriptions with current rules. Check Git history for path moves and change logs, and keep design decisions and their rationale in the documentation.

## Checkers and Design Decisions

- Authoritative gate and rule mapping: [Rule-to-Enforcement Mapping in AGENTS.md](../../AGENTS.md#rule-to-enforcement-mapping)
- Rust structural rules and checker definitions: [tools/syn-check/README.md](../../tools/syn-check/README.md), [coding-rules.md](coding-rules.md) ([日本語](coding-rules.ja.md))
- Porting rules summary: [porting-rules.md](porting-rules.md) ([日本語](porting-rules.ja.md))
- Design decision records: [docs/decisions/pekko-semantics-first.md](../decisions/pekko-semantics-first.md), [docs/decisions/scala-java-to-rust-correspondence.md](../decisions/scala-java-to-rust-correspondence.md)
- Known differences from Apache Pekko v2.0.0: [docs/pekko-differences/README.md](../pekko-differences/README.md)
- Bug shift-left taxonomy and checks: [docs/design/bug-shift-left.md](../design/bug-shift-left.md)
- Formal verification catch metrics (N/M): [docs/design/formal-verification-catches.md](../design/formal-verification-catches.md)
- Lean verification pilot and layout: [docs/design/lean-pilot.md](../design/lean-pilot.md)
- MBT / Quint registry schema: [docs/design/issue-1341-registry-split.md](../design/issue-1341-registry-split.md)
- Public API verification coverage ledger: [Public API Verification Coverage](../verification/public-api-coverage.md)
