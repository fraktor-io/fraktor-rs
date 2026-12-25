// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Contract for lazy HOCON `${path}` and `${?path}` substitution resolution with
// cycle detection and expansion budgets (#1013, Slice CFG-10).
//
// Behavioral reference: Lightbend `config` v1.4.9 (Apache-2.0, #974 exception):
// - `HOCON.md#substitutions`: required `${path}` fails when absent; optional
//   `${?path}` removes its field when absent; cycles without optional links fail.
// - `ConfigSubstitutionTest.scala`: `resolveMissingThrows`, `chainSubstitutions`,
//   `throwOnCycles`, `throwOnOptionalReferenceToNonOptionalCycle`,
//   `optionalLinkCyclesActLikeUndefined`.
// - `docs/design/config-hocon-architecture.md` §5.3 and §5.6: bounded expansion
//   budget and total resolved-or-error outcome (`noPartialSuccess`).
//
// `rule` is `"hocon"` for the contract. The other values break one rule each
// for negative control MBT replay.
module config_resolution {
  pure val KEYS: Set[str] = Set("a", "b", "c")
  pure val TARGETS: Set[str] = Set("a", "b", "c", "m")

  var rule: str
  var kind: str -> str
  var target: str -> str
  var budgetLimit: int
  var phase: str
  var errKind: str
  var resolvedKeys: str -> str
  var stepsUsed: int

  // Follow required edges up to 3 hops from `start` to detect if `start` lies on
  // a required-only cycle.
  pure def reqNext(k: str, ks: str -> str, ts: str -> str): str =
    if (k.in(KEYS) and ks.get(k) == "req") ts.get(k) else ""

  pure def inReqCycle(start: str, ks: str -> str, ts: str -> str): bool = {
    val n1 = reqNext(start, ks, ts)
    val n2 = reqNext(n1, ks, ts)
    val n3 = reqNext(n2, ks, ts)
    n1 == start or n2 == start or n3 == start
  }

  pure def hasRequiredCycle(ks: str -> str, ts: str -> str): bool =
    inReqCycle("a", ks, ts) or inReqCycle("b", ks, ts) or inReqCycle("c", ks, ts)

  // Follow any edge (req or opt) one hop.
  pure def anyNext(k: str, ks: str -> str, ts: str -> str): str =
    if (k.in(KEYS) and (ks.get(k) == "req" or ks.get(k) == "opt")) ts.get(k) else ""

  // Outcome of resolving a single key `k` in a 3-key graph (no required cycles):
  // returns "val", "absent", "unresolved", or "cycle".
  pure def evalKey(k: str, ks: str -> str, ts: str -> str): str = {
    if (not(k.in(KEYS)) or ks.get(k) == "absent") {
      "absent"
    } else if (ks.get(k) == "lit") {
      "val"
    } else {
      val k1 = ts.get(k)
      val opt0 = ks.get(k) == "opt"
      if (k1 == k) {
        if (opt0) "absent" else "cycle"
      } else if (not(k1.in(KEYS)) or ks.get(k1) == "absent") {
        if (opt0) "absent" else "unresolved"
      } else if (ks.get(k1) == "lit") {
        "val"
      } else {
        val k2 = ts.get(k1)
        val opt1 = ks.get(k1) == "opt"
        if (k2 == k) {
          if (opt0 or opt1) "absent" else "cycle"
        } else if (k2 == k1) {
          if (opt1) (if (opt0) "absent" else "unresolved") else "cycle"
        } else if (not(k2.in(KEYS)) or ks.get(k2) == "absent") {
          if (opt0 or opt1) (if (opt1 and not(opt0)) "unresolved" else "absent") else "unresolved"
        } else if (ks.get(k2) == "lit") {
          "val"
        } else {
          val k3 = ts.get(k2)
          val opt2 = ks.get(k2) == "opt"
          if (k3 == k) {
            if (opt0 or opt1 or opt2) "absent" else "cycle"
          } else if (k3 == k1) {
            if (opt1 or opt2) (if (opt0) "absent" else "unresolved") else "cycle"
          } else if (k3 == k2) {
            if (opt2) (if (opt0) "absent" else "unresolved") else "cycle"
          } else if (not(k3.in(KEYS)) or ks.get(k3) == "absent") {
            if (opt2) (if (opt0) "absent" else "unresolved") else "unresolved"
          } else if (ks.get(k3) == "lit") {
            "val"
          } else {
            "absent"
          }
        }
      }
    }
  }

  // Number of substitution hops initiated by key `k` (0 for absent/lit, 1..3 for chains).
  pure def keyCost(k: str, ks: str -> str, ts: str -> str): int =
    if (not(k.in(KEYS)) or ks.get(k) == "absent" or ks.get(k) == "lit") {
      0
    } else {
      val k1 = ts.get(k)
      if (not(k1.in(KEYS)) or k1 == k or ks.get(k1) == "absent" or ks.get(k1) == "lit") {
        1
      } else {
        val k2 = ts.get(k1)
        if (not(k2.in(KEYS)) or k2 == k or k2 == k1 or ks.get(k2) == "absent" or ks.get(k2) == "lit") {
          2
        } else {
          3
        }
      }
    }

  pure def totalCost(ks: str -> str, ts: str -> str): int =
    keyCost("a", ks, ts) + keyCost("b", ks, ts) + keyCost("c", ks, ts)

  pure def emptyResolved: str -> str =
    Map("a" -> "absent", "b" -> "absent", "c" -> "absent")

  action initWith(r: str): bool = all {
    rule' = r,
    kind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
    target' = Map("a" -> "", "b" -> "", "c" -> ""),
    budgetLimit' = 4,
    phase' = "edit",
    errKind' = "none",
    resolvedKeys' = emptyResolved,
    stepsUsed' = 0,
  }

  action init = initWith("hocon")
  // Mutant 1: skips cycle reporting and misclassifies required cycles as unresolved.
  action initSkipCycleCheck = initWith("skipCycleCheck")
  // Mutant 2: fails resolution on missing optional substitutions instead of omitting them.
  action initOptionalMissingFails = initWith("optionalMissingFails")

  action setLit(k: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    kind' = kind.set(k, "lit"),
    target' = target.set(k, ""),
    rule' = rule,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action setReq(k: str, t: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    t.in(TARGETS),
    kind' = kind.set(k, "req"),
    target' = target.set(k, t),
    rule' = rule,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action setOpt(k: str, t: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    t.in(TARGETS),
    kind' = kind.set(k, "opt"),
    target' = target.set(k, t),
    rule' = rule,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action setBudget(limit: int): bool = all {
    phase == "edit",
    limit.in(Set(1, 2, 4)),
    budgetLimit' = limit,
    rule' = rule,
    kind' = kind,
    target' = target,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action runResolve: bool = {
    val ra = evalKey("a", kind, target)
    val rb = evalKey("b", kind, target)
    val rc = evalKey("c", kind, target)
    val cost = totalCost(kind, target)
    val hasCyc = hasRequiredCycle(kind, target)
    val hasUnres = ra == "unresolved" or rb == "unresolved" or rc == "unresolved"
    val hasOptMissing =
      (kind.get("a") == "opt" and ra == "absent")
        or (kind.get("b") == "opt" and rb == "absent")
        or (kind.get("c") == "opt" and rc == "absent")
    val overBudget = cost > budgetLimit
    val nextErr =
      if (hasCyc) {
        if (rule == "skipCycleCheck") "unresolved" else "cycle"
      } else if (hasUnres) {
        "unresolved"
      } else if (rule == "optionalMissingFails" and hasOptMissing) {
        "unresolved"
      } else if (overBudget) {
        "budget"
      } else {
        "none"
      }
    all {
      phase == "edit",
      rule' = rule,
      kind' = kind,
      target' = target,
      budgetLimit' = budgetLimit,
      stepsUsed' = if (overBudget) budgetLimit else cost,
      phase' = if (nextErr == "none") "resolved" else "error",
      errKind' = nextErr,
      resolvedKeys' = if (nextErr == "none") Map("a" -> ra, "b" -> rb, "c" -> rc) else emptyResolved,
    }
  }

  action idle: bool = all {
    phase != "edit",
    rule' = rule,
    kind' = kind,
    target' = target,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action step = any {
    nondet k = oneOf(KEYS)
    setLit(k),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setReq(k, t),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setOpt(k, t),
    nondet limit = oneOf(Set(1, 2, 4))
    setBudget(limit),
    runResolve,
    idle,
  }

  val noPartialSuccess: bool =
    (phase == "resolved" implies (errKind == "none" and KEYS.forall(k => resolvedKeys.get(k) == "val" or resolvedKeys.get(k) == "absent")))
      and (phase == "error" implies (errKind != "none" and KEYS.forall(k => resolvedKeys.get(k) == "absent")))

  val cycleIffGraphCycle: bool =
    (phase == "resolved" implies not(hasRequiredCycle(kind, target)))
      and ((phase == "error" and errKind != "budget") implies ((errKind == "cycle") == hasRequiredCycle(kind, target)))

  val optionalMissingRemoves: bool =
    (phase == "resolved" implies KEYS.forall(k =>
      (kind.get(k) == "opt" and evalKey(k, kind, target) == "absent") implies resolvedKeys.get(k) == "absent"
    ))
      and ((phase == "error" and errKind == "unresolved") implies (
        evalKey("a", kind, target) == "unresolved"
          or evalKey("b", kind, target) == "unresolved"
          or evalKey("c", kind, target) == "unresolved"
      ))

  val budgetBound: bool =
    stepsUsed >= 0 and stepsUsed <= budgetLimit

  val invariant: bool =
    noPartialSuccess and cycleIffGraphCycle and optionalMissingRemoves and budgetBound

  run resolvedChainTest =
    init
      .then(setLit("c"))
      .then(setReq("b", "c"))
      .then(setReq("a", "b"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "val" and resolvedKeys.get("b") == "val" and resolvedKeys.get("c") == "val")

  run optionalMissingRemovesTest =
    init
      .then(setOpt("a", "m"))
      .then(setLit("b"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "absent" and resolvedKeys.get("b") == "val")

  run requiredCycleDetectedTest =
    init
      .then(setReq("a", "b"))
      .then(setReq("b", "a"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "cycle")

  run optionalLinkCycleOmittedTest =
    init
      .then(setOpt("a", "b"))
      .then(setOpt("b", "a"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "absent" and resolvedKeys.get("b") == "absent")

  run budgetExceededTest =
    init
      .then(setBudget(1))
      .then(setLit("c"))
      .then(setReq("b", "c"))
      .then(setReq("a", "b"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "budget" and stepsUsed == 1)
}
