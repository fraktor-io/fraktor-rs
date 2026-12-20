// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pure verification decision for runtime MBT trace evidence (#1982).
//
// Each registration in mbt-replays/*.json expects at least one runtime evidence
// record matching (registration identity, canonical spec path) with steps_replayed >= 1,
// and the evidence input itself must contain no malformed JSONL lines.
module mbt_evidence {
  type Observation = {
    malformed: bool,
    recordPresent: bool,
    specMatches: bool,
    stepsReplayed: int,
    conflictingSpec: bool,
  }

  // Verdict priority matches mbt-evidence::decision::evaluate:
  // 1. malformed input fails closed before trusting any record
  // 2. missing record fails with "missing_record"
  // 3. conflicting records for the same test fail with "conflicting_spec"
  // 4. wrong spec fails with "spec_mismatch"
  // 5. zero steps fails with "zero_steps"
  // 6. otherwise accepted ("ok")
  pure def verdict(obs: Observation): str =
    if (obs.malformed) "malformed_input"
    else if (not(obs.recordPresent)) "missing_record"
    else if (obs.conflictingSpec) "conflicting_spec"
    else if (not(obs.specMatches)) "spec_mismatch"
    else if (obs.stepsReplayed < 1) "zero_steps"
    else "ok"

  pure def mk(
    malformed: bool,
    recordPresent: bool,
    specMatches: bool,
    stepsReplayed: int,
    conflictingSpec: bool
  ): Observation = {
    malformed: malformed,
    recordPresent: recordPresent,
    specMatches: specMatches,
    stepsReplayed: stepsReplayed,
    conflictingSpec: conflictingSpec,
  }

  // Deterministic sequence covering every verdict and boundary transition.
  pure val cases = [
    // Valid evidence with 1 replayed step.
    mk(false, true, true, 1, false),
    // Valid evidence with multiple replayed steps.
    mk(false, true, true, 5, false),
    // Stub test: recorded but 0 steps replayed.
    mk(false, true, true, 0, false),
    // Wrong spec replayed for this registration.
    mk(false, true, false, 3, false),
    // Registration never emitted any runtime evidence record.
    mk(false, false, false, 0, false),
    // Conflicting specs emitted for the same registration identity.
    mk(false, true, true, 2, true),
    // Malformed JSONL line in evidence input fails closed even when a valid record exists.
    mk(true, true, true, 4, false),
    // Missing record takes precedence over spec mismatch and zero steps.
    mk(false, false, true, 0, false),
  ]

  var index: int
  var current: Observation
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val acceptedImpliesValid =
    (result == "ok") == (
      not(current.malformed)
      and current.recordPresent
      and not(current.conflictingSpec)
      and current.specMatches
      and current.stepsReplayed >= 1
    )

  val allVerdictsCovered =
    Set("ok", "zero_steps", "spec_mismatch", "missing_record", "conflicting_spec", "malformed_input")
      .forall(v => cases.indices().exists(i => verdict(cases[i]) == v))

  val safe = acceptedImpliesValid and allVerdictsCovered

  run verdictsTest = init.expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "zero_steps")
    .then(step).expect(result == "spec_mismatch")
    .then(step).expect(result == "missing_record")
    .then(step).expect(result == "conflicting_spec")
    .then(step).expect(result == "malformed_input")
    .then(step).expect(result == "missing_record")
}
