---
name: Bug Report
about: Report a bug (adds the bug label)
labels: ["bug"]
---

# Trigger
(Quint counterexample / upstream Pekko v2.0.0 comparison / review finding / known bug reproduction, etc.)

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
