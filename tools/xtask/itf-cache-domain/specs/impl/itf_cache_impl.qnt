// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// State-transition model for `tools/xtask/itf-cache-domain` (#2879, #2887):
// schema validation, dual SHA-256 closure verification, ITF JSON structural/kind/symbol
// verification (Req 2), and fail-closed 1:1 replay-to-manifest coverage (Req 1).
//
// Apache Pekko v2.0.0 has no counterpart: this is repository verification tooling.
module itf_cache_impl {
  import itf_cache_rules as contract from "../interface/itf_cache_contract"

  pure val SCHEMA_FAULTS = Set(
    "valid",
    "invalid_entry_id",
    "invalid_spec_path",
    "invalid_trace_path",
    "run_specifies_test",
    "test_missing_name",
    "test_specifies_run_fields",
    "test_enables_mbt",
    "invalid_qnt_hash",
    "invalid_itf_hash"
  )

  pure val CLOSURE_OBS = Set(
    "hash_matches",
    "hash_mismatch",
    "missing_root",
    "missing_import",
    "cyclic_import",
    "parse_failed",
    "unreadable"
  )

  pure val KINDS = Set("run", "test")
  pure val VERSIONS = Set(1, 2)
  pure val COUNTS = Set(0, 1, 2)

  type Event =
    | Started
    | EvalSchema({ fault: str })
    | EvalClosure({ obs: str })
    | EvalTrace({
        present: bool,
        hashOk: bool,
        jsonOk: bool,
        statesOk: bool,
        metaOk: bool,
        k: str,
        mMbt: bool,
        tMbt: bool,
        symOk: bool
      })
    | EvalCoverage({
        reqFull: bool,
        readable: bool,
        reqTargets: int,
        uncovered: int,
        orphaned: int
      })
    | SetSchemaVersion({ ver: int })

  var event: Event
  var schemaVersion: int
  var schemaFault: str
  var closureObs: str
  var tracePresent: bool
  var hashMatches: bool
  var jsonValid: bool
  var hasNonEmptyStates: bool
  var metaValid: bool
  var kind: str
  var manifestMbt: bool
  var traceHasMbtMeta: bool
  var symbolPresentInQnt: bool
  var requireFullCoverage: bool
  var replaysReadable: bool
  var requiredTargets: int
  var uncoveredTargets: int
  var orphanedEntries: int

  var entryVerdict: str
  var closureVerdict: str
  var traceVerdict: str
  var coverageVerdict: str
  var manifestVerdict: str
  var seen: contract::Contract

  pure def computeClosureVerdict(obs: str): str =
    if (obs == "hash_matches") "ok"
    else if (obs == "hash_mismatch") "qnt_drift"
    else if (obs == "missing_root") "missing_qnt"
    else if (obs == "missing_import") "missing_import"
    else if (obs == "cyclic_import") "cyclic_import"
    else if (obs == "parse_failed") "unparseable_qnt"
    else "unreadable_qnt"

  pure def computeTraceVerdict(
    present: bool,
    hashOk: bool,
    jsonOk: bool,
    statesOk: bool,
    metaOk: bool,
    k: str,
    mMbt: bool,
    tMbt: bool,
    symOk: bool
  ): str =
    if (not(present)) "missing_trace"
    else if (not(hashOk)) "trace_tamper"
    else if (not(jsonOk)) "invalid_trace_json"
    else if (not(statesOk)) "empty_trace_states"
    else if (not(metaOk)) "invalid_trace_meta"
    else if (not(contract::kindConsistent(k, mMbt, tMbt))) "trace_kind_mismatch"
    else if (not(symOk)) "missing_spec_symbol"
    else "valid"

  pure def computeEntryVerdict(sFault: str, cVerdict: str, tVerdict: str): str =
    if (sFault != "valid") "schema_failed"
    else if (and { cVerdict == "ok", tVerdict == "valid" }) "pass"
    else "failed"

  pure def computeCoverageVerdict(
    reqFull: bool,
    readable: bool,
    reqTargets: int,
    uncovered: int,
    orphaned: int
  ): str =
    if (not(reqFull)) "not_required"
    else if (not(readable)) "replays_unreadable"
    else if (reqTargets == 0) "no_quint_targets"
    else if (and { uncovered > 0, orphaned > 0 }) "uncovered_and_orphaned"
    else if (uncovered > 0) "uncovered_targets"
    else if (orphaned > 0) "orphaned_entries"
    else "covered"

  pure def computeManifestVerdict(ver: int, eVerdict: str, covVerdict: str): str =
    if (ver != 1) "invalid_schema_version"
    else if (eVerdict != "pass") "entry_failed"
    else if (or { covVerdict == "covered", covVerdict == "not_required" }) "pass"
    else "coverage_failed"

  pure def mkObs(
    ver: int,
    sFault: str,
    cObs: str,
    present: bool,
    hashOk: bool,
    jsonOk: bool,
    statesOk: bool,
    metaOk: bool,
    k: str,
    mMbt: bool,
    tMbt: bool,
    symOk: bool,
    reqFull: bool,
    readable: bool,
    reqTargets: int,
    uncovered: int,
    orphaned: int,
    eVerdict: str,
    cVerdict: str,
    tVerdict: str,
    covVerdict: str,
    mVerdict: str
  ): contract::Observation = {
    schemaVersion: ver,
    schemaValid: sFault == "valid",
    closureObs: cObs,
    tracePresent: present,
    hashMatches: hashOk,
    jsonValid: jsonOk,
    hasNonEmptyStates: statesOk,
    metaValid: metaOk,
    kind: k,
    manifestMbt: mMbt,
    traceHasMbtMeta: tMbt,
    symbolPresentInQnt: symOk,
    requireFullCoverage: reqFull,
    replaysReadable: readable,
    requiredTargets: reqTargets,
    uncoveredTargets: uncovered,
    orphanedEntries: orphaned,
    entryVerdict: eVerdict,
    closureVerdict: cVerdict,
    traceVerdict: tVerdict,
    coverageVerdict: covVerdict,
    manifestVerdict: mVerdict,
  }

  action applyState(
    ev: Event,
    ver: int,
    sFault: str,
    cObs: str,
    present: bool,
    hashOk: bool,
    jsonOk: bool,
    statesOk: bool,
    metaOk: bool,
    k: str,
    mMbt: bool,
    tMbt: bool,
    symOk: bool,
    reqFull: bool,
    readable: bool,
    reqTargets: int,
    uncovered: int,
    orphaned: int,
    prevSeen: contract::Contract
  ): bool = {
    val cVerdict = computeClosureVerdict(cObs)
    val tVerdict = computeTraceVerdict(present, hashOk, jsonOk, statesOk, metaOk, k, mMbt, tMbt, symOk)
    val eVerdict = computeEntryVerdict(sFault, cVerdict, tVerdict)
    val covVerdict = computeCoverageVerdict(reqFull, readable, reqTargets, uncovered, orphaned)
    val mVerdict = computeManifestVerdict(ver, eVerdict, covVerdict)
    val obs = mkObs(
      ver, sFault, cObs, present, hashOk, jsonOk, statesOk, metaOk, k, mMbt, tMbt, symOk,
      reqFull, readable, reqTargets, uncovered, orphaned, eVerdict, cVerdict, tVerdict, covVerdict, mVerdict
    )
    all {
      event' = ev,
      schemaVersion' = ver,
      schemaFault' = sFault,
      closureObs' = cObs,
      tracePresent' = present,
      hashMatches' = hashOk,
      jsonValid' = jsonOk,
      hasNonEmptyStates' = statesOk,
      metaValid' = metaOk,
      kind' = k,
      manifestMbt' = mMbt,
      traceHasMbtMeta' = tMbt,
      symbolPresentInQnt' = symOk,
      requireFullCoverage' = reqFull,
      replaysReadable' = readable,
      requiredTargets' = reqTargets,
      uncoveredTargets' = uncovered,
      orphanedEntries' = orphaned,
      entryVerdict' = eVerdict,
      closureVerdict' = cVerdict,
      traceVerdict' = tVerdict,
      coverageVerdict' = covVerdict,
      manifestVerdict' = mVerdict,
      seen' = contract::observe(prevSeen, obs),
    }
  }

  action init = applyState(
    Started,
    1, "valid", "hash_matches",
    true, true, true, true, true, "run", true, true, true,
    true, true, 2, 0, 0,
    contract::fresh
  )

  action evaluateSchema(sFault: str): bool = applyState(
    EvalSchema({ fault: sFault }),
    schemaVersion, sFault, closureObs,
    tracePresent, hashMatches, jsonValid, hasNonEmptyStates, metaValid, kind, manifestMbt, traceHasMbtMeta, symbolPresentInQnt,
    requireFullCoverage, replaysReadable, requiredTargets, uncoveredTargets, orphanedEntries,
    seen
  )

  action evaluateClosure(cObs: str): bool = applyState(
    EvalClosure({ obs: cObs }),
    schemaVersion, schemaFault, cObs,
    tracePresent, hashMatches, jsonValid, hasNonEmptyStates, metaValid, kind, manifestMbt, traceHasMbtMeta, symbolPresentInQnt,
    requireFullCoverage, replaysReadable, requiredTargets, uncoveredTargets, orphanedEntries,
    seen
  )

  action evaluateTrace(
    present: bool,
    hashOk: bool,
    jsonOk: bool,
    statesOk: bool,
    metaOk: bool,
    k: str,
    mMbt: bool,
    tMbt: bool,
    symOk: bool
  ): bool = applyState(
    EvalTrace({
      present: present,
      hashOk: hashOk,
      jsonOk: jsonOk,
      statesOk: statesOk,
      metaOk: metaOk,
      k: k,
      mMbt: mMbt,
      tMbt: tMbt,
      symOk: symOk,
    }),
    schemaVersion, schemaFault, closureObs,
    present, hashOk, jsonOk, statesOk, metaOk, k, mMbt, tMbt, symOk,
    requireFullCoverage, replaysReadable, requiredTargets, uncoveredTargets, orphanedEntries,
    seen
  )

  action evaluateCoverage(
    reqFull: bool,
    readable: bool,
    reqTargets: int,
    uncovered: int,
    orphaned: int
  ): bool = applyState(
    EvalCoverage({
      reqFull: reqFull,
      readable: readable,
      reqTargets: reqTargets,
      uncovered: uncovered,
      orphaned: orphaned,
    }),
    schemaVersion, schemaFault, closureObs,
    tracePresent, hashMatches, jsonValid, hasNonEmptyStates, metaValid, kind, manifestMbt, traceHasMbtMeta, symbolPresentInQnt,
    reqFull, readable, reqTargets, uncovered, orphaned,
    seen
  )

  action setSchemaVersion(ver: int): bool = applyState(
    SetSchemaVersion({ ver: ver }),
    ver, schemaFault, closureObs,
    tracePresent, hashMatches, jsonValid, hasNonEmptyStates, metaValid, kind, manifestMbt, traceHasMbtMeta, symbolPresentInQnt,
    requireFullCoverage, replaysReadable, requiredTargets, uncoveredTargets, orphanedEntries,
    seen
  )

  action step = {
    nondet sFault = SCHEMA_FAULTS.oneOf()
    nondet cObs = CLOSURE_OBS.oneOf()
    nondet present = Set(true, false).oneOf()
    nondet hashOk = Set(true, false).oneOf()
    nondet jsonOk = Set(true, false).oneOf()
    nondet statesOk = Set(true, false).oneOf()
    nondet metaOk = Set(true, false).oneOf()
    nondet k = KINDS.oneOf()
    nondet mMbt = Set(true, false).oneOf()
    nondet tMbt = Set(true, false).oneOf()
    nondet symOk = Set(true, false).oneOf()
    nondet reqFull = Set(true, false).oneOf()
    nondet readable = Set(true, false).oneOf()
    nondet reqTargets = COUNTS.oneOf()
    nondet uncovered = COUNTS.oneOf()
    nondet orphaned = COUNTS.oneOf()
    nondet ver = VERSIONS.oneOf()
    any {
      evaluateSchema(sFault),
      evaluateClosure(cObs),
      evaluateTrace(present, hashOk, jsonOk, statesOk, metaOk, k, mMbt, tMbt, symOk),
      evaluateCoverage(reqFull, readable, reqTargets, uncovered, orphaned),
      setSchemaVersion(ver),
    }
  }

  invariant contractKept = contract::contractHolds(seen)

  val schemaCheckedBeforeIo =
    (schemaFault != "valid") implies (entryVerdict == "schema_failed")

  val dualHashSoundness =
    (closureObs != "hash_matches" or not(tracePresent) or not(hashMatches))
      implies (entryVerdict != "pass")

  val traceStructureSoundness =
    (not(jsonValid) or not(hasNonEmptyStates) or not(metaValid)
      or not(contract::kindConsistent(kind, manifestMbt, traceHasMbtMeta))
      or not(symbolPresentInQnt))
      implies (entryVerdict != "pass")

  val coverageOneToOneSoundness =
    requireFullCoverage implies (
      (coverageVerdict == "covered") iff and {
        replaysReadable,
        requiredTargets > 0,
        uncoveredTargets == 0,
        orphanedEntries == 0,
      }
    )

  val manifestPassIffAllHold =
    (manifestVerdict == "pass") iff and {
      schemaVersion == 1,
      entryVerdict == "pass",
      or { coverageVerdict == "covered", coverageVerdict == "not_required" },
    }

  val invariant = and {
    contractKept,
    schemaCheckedBeforeIo,
    dualHashSoundness,
    traceStructureSoundness,
    coverageOneToOneSoundness,
    manifestPassIffAllHold,
  }

  run schemaBeforeIoTest =
    init
      .then(evaluateSchema("invalid_spec_path"))
      .then(evaluateClosure("missing_root"))
      .then(evaluateSchema("test_enables_mbt"))
      .then(evaluateSchema("valid"))
      .then(evaluateClosure("hash_matches"))
      .expect(and { invariant, manifestVerdict == "pass" })

  run qntDriftTest =
    init
      .then(evaluateClosure("hash_mismatch"))
      .then(evaluateClosure("missing_import"))
      .then(evaluateClosure("cyclic_import"))
      .then(evaluateClosure("hash_matches"))
      .expect(and { invariant, manifestVerdict == "pass" })

  run traceTamperTest =
    init
      .then(evaluateTrace(true, false, true, true, true, "run", true, true, true))
      .then(evaluateTrace(false, false, false, false, false, "run", true, false, true))
      .then(evaluateTrace(true, true, true, true, true, "run", true, true, true))
      .expect(and { invariant, manifestVerdict == "pass" })

  run traceStructureTest =
    init
      .then(evaluateTrace(true, true, false, false, false, "run", true, true, true))
      .then(evaluateTrace(true, true, true, false, true, "run", true, true, true))
      .then(evaluateTrace(true, true, true, true, false, "run", true, true, true))
      .then(evaluateTrace(true, true, true, true, true, "run", true, false, true))
      .then(evaluateTrace(true, true, true, true, true, "test", false, true, true))
      .then(evaluateTrace(true, true, true, true, true, "test", false, false, false))
      .then(evaluateTrace(true, true, true, true, true, "test", false, false, true))
      .expect(and { invariant, manifestVerdict == "pass" })

  run coverageTest =
    init
      .then(evaluateCoverage(true, true, 2, 1, 0))
      .then(evaluateCoverage(true, true, 2, 0, 1))
      .then(evaluateCoverage(true, true, 2, 1, 1))
      .then(evaluateCoverage(true, false, 0, 0, 0))
      .then(evaluateCoverage(true, true, 0, 0, 0))
      .then(evaluateCoverage(false, false, 0, 2, 2))
      .then(evaluateCoverage(true, true, 2, 0, 0))
      .expect(and { invariant, manifestVerdict == "pass" })

  run fullLifecycleTest =
    init
      .then(evaluateSchema("invalid_trace_path"))
      .then(evaluateSchema("valid"))
      .then(evaluateClosure("hash_mismatch"))
      .then(evaluateClosure("hash_matches"))
      .then(evaluateTrace(true, true, true, false, true, "run", true, true, true))
      .then(evaluateTrace(true, true, true, true, true, "run", true, false, true))
      .then(evaluateTrace(true, true, true, true, true, "test", false, false, false))
      .then(evaluateTrace(true, true, true, true, true, "test", false, false, true))
      .then(evaluateCoverage(true, true, 2, 1, 0))
      .then(evaluateCoverage(true, true, 2, 0, 1))
      .then(evaluateCoverage(true, true, 2, 0, 0))
      .then(setSchemaVersion(2))
      .then(setSchemaVersion(1))
      .expect(and { invariant, manifestVerdict == "pass" })
}
