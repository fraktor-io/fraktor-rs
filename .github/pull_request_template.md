<!-- Use Closes #<issue> to link the issue this pull request closes. -->

## Why

## What changed

## Scope

## Verification

Check each item when the cited evidence confirms coverage. You can cite existing evidence that covers the changed code or specification. Leave unverified or inapplicable items unchecked and state the reason for each. Ordinary tests and a passing workflow do not replace this evidence.

- [ ] **Quint specification.** Give the `.qnt` path and the name and result of a run or invariant that covers the changed behavior.
- [ ] **Model-based replay.** Give the `mbt-replays/` registration paths and the test names and results for the positive replay and negative control that exercise the changed code path.
- [ ] **Lean domain proof.** Give the Lean proof file, theorem names, and proof result for the affected domain model.
- [ ] **Quint verification through Veil.** State whether Lean verified the Quint specification through Veil. Cite the proof file, the invariants it proves, and the verification result.

<!-- When closing a bug issue, add the per-issue MBT declaration and the Shift-Left Analysis section.
See https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md#3-quint-and-mbt
and https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/testing-and-verification.md#4-bug-shift-left
-->
