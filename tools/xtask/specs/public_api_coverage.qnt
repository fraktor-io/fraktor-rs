// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Batched single-run MBT verification, deduplication, and entry classification for xtask public-api-coverage (#1909, #1741).
module public_api_coverage {
  type StepInput = {
    inInventory: bool,
    inLedger: bool,
    profileKnown: bool,
    isExcluded: bool,
    exclusionKind: str,
    inLegacyBaseline: bool,
    isNamespace: bool,
    isTestkit: bool,
    sharedReplay: bool,
    profileASchemaOk: bool,
    profileAPosOk: bool,
    profileACtrlOk: bool,
    profileBSchemaOk: bool,
    profileBPosOk: bool,
    profileBCtrlOk: bool,
  }

  type Verdict = {
    exclusionValid: bool,
    entryVerdict: str,
    batchAction: str,
    uniqueBatchSize: int,
    profileAVerdict: str,
    profileBVerdict: str,
    gateOutcome: str,
  }

  pure def exclusionApplies(c: StepInput): bool = {
    if (c.exclusionKind == "baseline-gap") c.inLegacyBaseline
    else if (c.exclusionKind == "reexport-facade") c.isNamespace
    else if (c.exclusionKind == "test-harness") c.isTestkit
    else true
  }

  pure def classifyEntry(c: StepInput, exclOk: bool): str = {
    if (c.inInventory and not(c.inLedger)) "unregistered"
    else if (not(c.inInventory) and c.inLedger) "stale"
    else if (not(c.inInventory) and not(c.inLedger)) "absent"
    else if (not(c.profileKnown)) "unknown_profile"
    else if (c.isExcluded) {
      if (exclOk) "excluded" else "invalid_exclusion"
    } else "verified"
  }

  pure def mbtVerdict(schemaOk: bool, posOk: bool, ctrlOk: bool): str = {
    if (schemaOk and posOk and ctrlOk) "passed" else "broken_evidence"
  }

  pure def evaluate(c: StepInput): Verdict = {
    val exclOk = exclusionApplies(c)
    val entry = classifyEntry(c, exclOk)
    val batchAction = if (c.sharedReplay) "reuse_cached" else "enqueue"
    val uniqueBatch = if (c.sharedReplay) 2 else 4
    val pA = mbtVerdict(c.profileASchemaOk, c.profileAPosOk, c.profileACtrlOk)
    val pB = if (c.sharedReplay) pA else mbtVerdict(c.profileBSchemaOk, c.profileBPosOk, c.profileBCtrlOk)
    val entryClean = entry == "verified" or entry == "excluded"
    val gate = if (entryClean and pA == "passed" and pB == "passed") "pass" else "fail"
    {
      exclusionValid: exclOk,
      entryVerdict: entry,
      batchAction: batchAction,
      uniqueBatchSize: uniqueBatch,
      profileAVerdict: pA,
      profileBVerdict: pB,
      gateOutcome: gate,
    }
  }

  pure def mk(
    inInventory: bool,
    inLedger: bool,
    profileKnown: bool,
    isExcluded: bool,
    exclusionKind: str,
    inLegacyBaseline: bool,
    isNamespace: bool,
    isTestkit: bool,
    sharedReplay: bool,
    profileASchemaOk: bool,
    profileAPosOk: bool,
    profileACtrlOk: bool,
    profileBSchemaOk: bool,
    profileBPosOk: bool,
    profileBCtrlOk: bool
  ): StepInput = {
    inInventory: inInventory,
    inLedger: inLedger,
    profileKnown: profileKnown,
    isExcluded: isExcluded,
    exclusionKind: exclusionKind,
    inLegacyBaseline: inLegacyBaseline,
    isNamespace: isNamespace,
    isTestkit: isTestkit,
    sharedReplay: sharedReplay,
    profileASchemaOk: profileASchemaOk,
    profileAPosOk: profileAPosOk,
    profileACtrlOk: profileACtrlOk,
    profileBSchemaOk: profileBSchemaOk,
    profileBPosOk: profileBPosOk,
    profileBCtrlOk: profileBCtrlOk,
  }

  pure val cases = [
    // 0: Verified API with two distinct passing MBT profiles (batch size = 4).
    mk(true, true, true, false, "none", false, false, false, false, true, true, true, true, true, true),
    // 1: Verified API with two profiles sharing the same MBT replay (deduplicated batch size = 2).
    mk(true, true, true, false, "none", false, false, false, true, true, true, true, true, true, true),
    // 2: Unregistered API fails gate even when all MBT replays pass.
    mk(true, false, false, false, "none", false, false, false, false, true, true, true, true, true, true),
    // 3: Stale API in ledger fails gate.
    mk(false, true, true, false, "none", false, false, false, false, true, true, true, true, true, true),
    // 4: Valid pure-dto-accessor exclusion passes gate.
    mk(true, true, true, true, "pure-dto-accessor", false, false, false, false, true, true, true, true, true, true),
    // 5: Invalid baseline-gap (not in pinned snapshot) is rejected.
    mk(true, true, true, true, "baseline-gap", false, false, false, false, true, true, true, true, true, true),
    // 6: Invalid reexport-facade on a non-namespace function is rejected.
    mk(true, true, true, true, "reexport-facade", false, false, false, false, true, true, true, true, true, true),
    // 7: Profile A passes while Profile B's positive replay fails; attribution isolates failure to Profile B.
    mk(true, true, true, false, "none", false, false, false, false, true, true, true, true, false, true),
    // 8: Profile A passes while Profile B's negative control fails; attribution isolates failure to Profile B.
    mk(true, true, true, false, "none", false, false, false, false, true, true, true, true, true, false),
  ]

  var index: int
  var current: StepInput
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = evaluate(cases[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val dedupNeverExceedsTotal =
    result.uniqueBatchSize <= 4
      and (current.sharedReplay implies (result.batchAction == "reuse_cached" and result.uniqueBatchSize == 2))
      and (not(current.sharedReplay) implies (result.batchAction == "enqueue" and result.uniqueBatchSize == 4))

  val batchedMatchesPerRef =
    (result.profileAVerdict == "passed") == (current.profileASchemaOk and current.profileAPosOk and current.profileACtrlOk)
      and (not(current.sharedReplay) implies
        ((result.profileBVerdict == "passed") == (current.profileBSchemaOk and current.profileBPosOk and current.profileBCtrlOk)))

  val failureIsolatedToBrokenProfile =
    (not(current.sharedReplay)
      and current.profileASchemaOk and current.profileAPosOk and current.profileACtrlOk
      and not(current.profileBSchemaOk and current.profileBPosOk and current.profileBCtrlOk))
      implies (result.profileAVerdict == "passed" and result.profileBVerdict == "broken_evidence")

  val unregisteredNeverVerified =
    (current.inInventory and not(current.inLedger)) implies
      (result.entryVerdict == "unregistered" and result.gateOutcome == "fail")

  val invalidExclusionRejected =
    (current.inInventory and current.inLedger and current.profileKnown and current.isExcluded and not(result.exclusionValid))
      implies (result.entryVerdict == "invalid_exclusion" and result.gateOutcome == "fail")

  val gatePassIffClean =
    (result.gateOutcome == "pass") ==
      ((result.entryVerdict == "verified" or result.entryVerdict == "excluded")
        and result.profileAVerdict == "passed"
        and result.profileBVerdict == "passed")

  val safe = and {
    dedupNeverExceedsTotal,
    batchedMatchesPerRef,
    failureIsolatedToBrokenProfile,
    unregisteredNeverVerified,
    invalidExclusionRejected,
    gatePassIffClean,
  }

  val invariant = safe

  run verdictsTest = init
    .expect(result.entryVerdict == "verified" and result.uniqueBatchSize == 4 and result.gateOutcome == "pass")
    .then(step).expect(result.batchAction == "reuse_cached" and result.uniqueBatchSize == 2 and result.gateOutcome == "pass")
    .then(step).expect(result.entryVerdict == "unregistered" and result.gateOutcome == "fail")
    .then(step).expect(result.entryVerdict == "stale" and result.gateOutcome == "fail")
    .then(step).expect(result.entryVerdict == "excluded" and result.gateOutcome == "pass")
    .then(step).expect(result.entryVerdict == "invalid_exclusion" and result.gateOutcome == "fail")
    .then(step).expect(result.entryVerdict == "invalid_exclusion" and result.gateOutcome == "fail")
    .then(step).expect(result.profileAVerdict == "passed" and result.profileBVerdict == "broken_evidence" and result.gateOutcome == "fail")
    .then(step).expect(result.profileAVerdict == "passed" and result.profileBVerdict == "broken_evidence" and result.gateOutcome == "fail")
}
