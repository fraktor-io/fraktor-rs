---
name: Bug Report
about: Report a production crate defect or real CI/operational failure (adds the bug label)
labels: ["bug"]
---

> **When to use `bug` vs `enhancement`**:
> - **Use `bug` (this template)** for: (1) defects in production crates (`crates/*`) affecting public behavior, invariants, safety, or Apache Pekko v2.0.0 compatibility; or (2) real operational, CI, or public-artifact failures (broken `main` CI, silent green on failure, false-pass required checks, broken public docs/badges).
> - **Use `Enhancement Request` (`enhancement` + `ci` / `area:formal-verification` / `security`) instead** for: (1) hardening internal checkers/linters (`tools/xtask`, `tools/syn-check`, workflow static parsers) against theoretical syntax edge cases or hypothetical adversarial workarounds that do not occur in current CI/repo usage; or (2) porting/migration subtasks (e.g., Python -> Rust `xtask` ports), file-rename debt burn-downs, and refactor splits — even when spawned from a parent `bug` issue (never mechanically inherit `bug` onto migration, refactor, or hardening child issues).

# Trigger
(Production crate defect, Quint counterexample, upstream Pekko v2.0.0 comparison, real CI/operational failure, etc.)

# Reproduction Steps
1.
2.
3.

# Expected Behavior

# Actual Behavior

# Impact
(Persisted data, public API, invariants/safety, or observed impact)

# Acceptance Criteria
- [ ] Given ..., returns ...

# Out of Scope

# Verification & Evidence
- Command: `...`

# Constraints
(All PRs and commit messages must be in English using Conventional Commits; no OpenJDK/GPL/LGPL/AGPL code or dependencies.)

# Why This Was Not Caught Earlier (Shift-Left)
- Escape cause category (1: missing spec intermediate/abnormal transition / 2: unseparated pure logic or missing Lean proof / 3: missing MBT wiring / 4: outside Quint & Lean):
- Earliest stage that could have caught it (Design / Spec / Quint / Static Check / Test Strength / Review / CI & Ops):
- Check to add at that stage (categories 1–3 must feed back into `.qnt`, `*-domain` + Lean 4, or real-path MBT in the fixing PR; see `docs/design/bug-shift-left.md` and `docs/guides/testing-and-verification.md`):
