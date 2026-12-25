// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Classification contract for `DurableStateError::is_revision_conflict`.
// Any `RevisionConflict` variant is classified as a revision conflict regardless
// of whether its diagnostic `expected` and `actual` revisions are equal or unequal;
// all four other variants are never classified as revision conflicts.
module persistence_state_error {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | ClassifyConflict({ exp: int, act: int })
    | ClassifyOther({ kind: str })

  var lastAction: Action
  var errorKind: str
  var expected: int
  var actual: int
  var conflict: bool

  action init = all {
    lastAction' = Init,
    errorKind' = "none",
    expected' = 0,
    actual' = 0,
    conflict' = false,
  }

  action classifyConflict(exp: int, act: int): bool = all {
    lastAction' = ClassifyConflict({ exp: exp, act: act }),
    errorKind' = "revision_conflict",
    expected' = exp,
    actual' = act,
    conflict' = true,
  }

  action classifyOther(kind: str): bool = all {
    lastAction' = ClassifyOther({ kind: kind }),
    errorKind' = kind, expected' = 0, actual' = 0, conflict' = false,
  }

  action step = any {
    classifyConflict(0, 0),
    classifyConflict(1, 1),
    classifyConflict(2, 1),
    classifyConflict(1, 2),
    classifyOther("rejected"),
    classifyOther("io_failure"),
    classifyOther("serialization"),
    classifyOther("unavailable"),
  }

  val validKind = errorKind.in(Set(
    "none", "revision_conflict", "rejected", "io_failure", "serialization", "unavailable"
  ))
  val conflictMatchesKind = conflict == (errorKind == "revision_conflict")
  val otherHasZeroRevisions = (errorKind != "revision_conflict") implies (expected == 0 and actual == 0)
  val nonNegativeRevisions = expected >= 0 and actual >= 0
  val invariant = validKind and conflictMatchesKind and otherHasZeroRevisions and nonNegativeRevisions

  run conflictRevisionsTest = init
    .then(classifyConflict(1, 1))
    .then(classifyConflict(0, 0))
    .then(classifyConflict(2, 1))
    .then(classifyConflict(1, 2))

  run otherVariantsTest = init
    .then(classifyOther("rejected"))
    .then(classifyOther("io_failure"))
    .then(classifyOther("serialization"))
    .then(classifyOther("unavailable"))

  run mixedClassificationTest = init
    .then(classifyOther("rejected"))
    .then(classifyConflict(1, 1))
    .then(classifyOther("io_failure"))
    .then(classifyConflict(2, 1))
    .then(classifyOther("serialization"))
    .then(classifyOther("unavailable"))
}
