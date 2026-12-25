// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Contract for lazy HOCON `${path}` and `${?path}` substitution resolution with
// cycle detection, merge stacks, self-referential windows, and expansion budgets
// (#1013 CFG-10, #1014 CFG-11, #1015 CFG-12).
//
// Behavioral reference: Lightbend `config` v1.4.9 (Apache-2.0, #974 exception):
// - `HOCON.md#substitutions`: required `${path}` fails when absent; optional
//   `${?path}` removes its field when absent; cycles without optional links fail.
// - `HOCON.md#duplicate-keys-and-object-merging`: merge stacks resolve in
//   definition order with the winning (last-defined) layer evaluated first.
// - `HOCON.md#self-referential-substitutions`: a self-reference reads the prior
//   definition strictly below its own in the merge stack instead of looping.
// - `ConfigSubstitutionTest.scala`: `resolveMissingThrows`, `chainSubstitutions`,
//   `throwOnCycles`, `throwOnOptionalReferenceToNonOptionalCycle`,
//   `optionalLinkCyclesActLikeUndefined`, `substSelfReference`,
//   `substSelfReferenceIndirect`.
// - `ConfigTest.scala`: `mergeOverrideObjectAndSubstitution`, `mergeHidesCycles`.
// - `docs/design/config-hocon-architecture.md` §5.3 and §5.6: bounded expansion
//   budget and total resolved-or-error outcome (`noPartialSuccess`).
//
// `rule` is `"hocon"` for the contract. The other values break one rule each
// for negative control MBT replay.
//
// `quint verify` proves `invariant` by induction, in
// `config_resolution_induction` below.
module config_resolution {
  pure val KEYS: Set[str] = Set("a", "b", "c")
  pure val TARGETS: Set[str] = Set("a", "b", "c", "m")

  var rule: str
  var kind: str -> str
  var target: str -> str
  var fbKind: str -> str
  var budgetLimit: int
  var phase: str
  var errKind: str
  var resolvedKeys: str -> str
  var stepsUsed: int

  pure def keyRank(k: str): int =
    if (k == "a") 0 else if (k == "b") 1 else 2

  // Follow required edges up to 3 hops from `start` to detect if `start` lies on
  // a required-only cycle without any prior fallback definition breaking the loop.
  pure def reqNext(k: str, ks: str -> str, ts: str -> str): str =
    if (k.in(KEYS) and ks.get(k) == "req") ts.get(k) else ""

  pure def inReqCycleNoSelfRef(start: str, ks: str -> str, ts: str -> str): bool = {
    val n1 = reqNext(start, ks, ts)
    val n2 = reqNext(n1, ks, ts)
    val n3 = reqNext(n2, ks, ts)
    n1 == start or n2 == start or n3 == start
  }

  pure def hasRequiredCycleNoSelfRef(ks: str -> str, ts: str -> str): bool =
    inReqCycleNoSelfRef("a", ks, ts) or inReqCycleNoSelfRef("b", ks, ts) or inReqCycleNoSelfRef("c", ks, ts)

  pure def inReqCycle(start: str, ks: str -> str, ts: str -> str, fbs: str -> str): bool = {
    val n1 = reqNext(start, ks, ts)
    val n2 = reqNext(n1, ks, ts)
    val n3 = reqNext(n2, ks, ts)
    (n1 == start and fbs.get(start) != "lit")
      or (n2 == start and fbs.get(start) != "lit" and fbs.get(n1) != "lit")
      or (n3 == start and fbs.get(start) != "lit" and fbs.get(n1) != "lit" and fbs.get(n2) != "lit")
  }

  pure def hasRequiredCycle(ks: str -> str, ts: str -> str, fbs: str -> str): bool =
    inReqCycle("a", ks, ts, fbs) or inReqCycle("b", ks, ts, fbs) or inReqCycle("c", ks, ts, fbs)

  pure def reqNextRev(k: str, ks: str -> str, ts: str -> str, fbs: str -> str): str =
    if (k.in(KEYS) and fbs.get(k) != "lit" and ks.get(k) == "req") ts.get(k) else ""

  pure def inReqCycleRev(start: str, ks: str -> str, ts: str -> str, fbs: str -> str): bool = {
    val n1 = reqNextRev(start, ks, ts, fbs)
    val n2 = reqNextRev(n1, ks, ts, fbs)
    val n3 = reqNextRev(n2, ks, ts, fbs)
    n1 == start or n2 == start or n3 == start
  }

  pure def hasRequiredCycleRev(ks: str -> str, ts: str -> str, fbs: str -> str): bool =
    inReqCycleRev("a", ks, ts, fbs) or inReqCycleRev("b", ks, ts, fbs) or inReqCycleRev("c", ks, ts, fbs)

  pure def fallbackRes(k: str, fbs: str -> str): str =
    if (fbs.get(k) == "lit") "fb" else "absent"

  pure def omitOrUnres(opt: bool, k: str, fbs: str -> str): str =
    if (opt) fallbackRes(k, fbs) else "unresolved"

  // Outcome of resolving a single key `k` in a 3-key graph with optional literal fallbacks:
  // returns "top", "fb", "absent", "unresolved", or "cycle".
  pure def evalKey(k: str, ks: str -> str, ts: str -> str, fbs: str -> str, r: str): str = {
    if (not(k.in(KEYS))) {
      "absent"
    } else if (r == "reverseMergeOrder" and fbs.get(k) == "lit") {
      "fb"
    } else if (ks.get(k) == "absent") {
      fallbackRes(k, fbs)
    } else if (ks.get(k) == "lit") {
      "top"
    } else {
      val k1 = ts.get(k)
      val opt0 = ks.get(k) == "opt"
      if (k1 == k) {
        if (r != "selfReferenceReadsCurrentValue" and fbs.get(k) == "lit") "fb"
        else if (opt0) fallbackRes(k, fbs)
        else "cycle"
      } else if (not(k1.in(KEYS))) {
        omitOrUnres(opt0, k, fbs)
      } else if (r == "reverseMergeOrder" and fbs.get(k1) == "lit") {
        "top"
      } else if (ks.get(k1) == "lit") {
        "top"
      } else if (ks.get(k1) == "absent") {
        if (fbs.get(k1) == "lit") "top" else omitOrUnres(opt0, k, fbs)
      } else {
        val k2 = ts.get(k1)
        val opt1 = ks.get(k1) == "opt"
        if (k2 == k) {
          if (r != "selfReferenceReadsCurrentValue" and (fbs.get(k) == "lit" or fbs.get(k1) == "lit")) {
            if (fbs.get(k) == "lit" and (fbs.get(k1) != "lit" or keyRank(k) < keyRank(k1))) "fb" else "top"
          } else if (opt1 and fbs.get(k1) == "lit") "top"
          else if (opt0) fallbackRes(k, fbs)
          else if (opt1) "unresolved"
          else "cycle"
        } else if (k2 == k1) {
          if (r != "selfReferenceReadsCurrentValue" and fbs.get(k1) == "lit") "top"
          else if (opt1) (if (fbs.get(k1) == "lit") "top" else omitOrUnres(opt0, k, fbs))
          else "cycle"
        } else if (not(k2.in(KEYS))) {
          if (opt1) (if (fbs.get(k1) == "lit") "top" else omitOrUnres(opt0, k, fbs)) else "unresolved"
        } else if (r == "reverseMergeOrder" and fbs.get(k2) == "lit") {
          "top"
        } else if (ks.get(k2) == "lit") {
          "top"
        } else if (ks.get(k2) == "absent") {
          if (fbs.get(k2) == "lit") "top"
          else if (opt1) (if (fbs.get(k1) == "lit") "top" else omitOrUnres(opt0, k, fbs))
          else "unresolved"
        } else {
          val k3 = ts.get(k2)
          val opt2 = ks.get(k2) == "opt"
          if (k3 == k) {
            if (r != "selfReferenceReadsCurrentValue" and (fbs.get(k) == "lit" or fbs.get(k1) == "lit" or fbs.get(k2) == "lit")) {
              if (fbs.get(k) == "lit"
                and (fbs.get(k1) != "lit" or keyRank(k) < keyRank(k1))
                and (fbs.get(k2) != "lit" or keyRank(k) < keyRank(k2))) "fb" else "top"
            } else if (opt2 and fbs.get(k2) == "lit") "top"
            else if (opt1 and fbs.get(k1) == "lit") "top"
            else if (opt0) fallbackRes(k, fbs)
            else if (opt1 or opt2) "unresolved"
            else "cycle"
          } else if (k3 == k1) {
            if (r != "selfReferenceReadsCurrentValue" and (fbs.get(k1) == "lit" or fbs.get(k2) == "lit")) "top"
            else if (opt2 and fbs.get(k2) == "lit") "top"
            else if (opt1 and fbs.get(k1) == "lit") "top"
            else if (opt1 or opt2) omitOrUnres(opt0, k, fbs)
            else "cycle"
          } else if (k3 == k2) {
            if (r != "selfReferenceReadsCurrentValue" and fbs.get(k2) == "lit") "top"
            else if (opt2) (if (fbs.get(k2) == "lit") "top" else if (opt1 and fbs.get(k1) == "lit") "top" else if (opt1) omitOrUnres(opt0, k, fbs) else "unresolved")
            else "cycle"
          } else if (not(k3.in(KEYS))) {
            if (opt2) (if (fbs.get(k2) == "lit") "top" else if (opt1 and fbs.get(k1) == "lit") "top" else if (opt1) omitOrUnres(opt0, k, fbs) else "unresolved") else "unresolved"
          } else if (ks.get(k3) == "lit" or fbs.get(k3) == "lit") {
            "top"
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
    fbKind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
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
  // Mutant 3: evaluates fallback layer before top layer in merge stacks.
  action initReverseMergeOrder = initWith("reverseMergeOrder")
  // Mutant 4: treats self-references as reading the current layer instead of strictly below.
  action initSelfReferenceReadsCurrentValue = initWith("selfReferenceReadsCurrentValue")

  action setLit(k: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    kind' = kind.set(k, "lit"),
    target' = target.set(k, ""),
    fbKind' = fbKind,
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
    fbKind' = fbKind,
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
    fbKind' = fbKind,
    rule' = rule,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action setFallbackLit(k: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    fbKind' = fbKind.set(k, "lit"),
    kind' = kind,
    target' = target,
    rule' = rule,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action setSelfRef(k: str): bool = all {
    phase == "edit",
    k.in(KEYS),
    fbKind' = fbKind.set(k, "lit"),
    kind' = kind.set(k, "req"),
    target' = target.set(k, k),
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
    fbKind' = fbKind,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
  }

  action runResolve: bool = {
    val ra = evalKey("a", kind, target, fbKind, rule)
    val rb = evalKey("b", kind, target, fbKind, rule)
    val rc = evalKey("c", kind, target, fbKind, rule)
    val cost = totalCost(kind, target)
    val hasCyc =
      if (rule == "reverseMergeOrder") hasRequiredCycleRev(kind, target, fbKind)
      else if (rule == "selfReferenceReadsCurrentValue") hasRequiredCycleNoSelfRef(kind, target)
      else hasRequiredCycle(kind, target, fbKind)
    val hasUnres = ra == "unresolved" or rb == "unresolved" or rc == "unresolved"
    val hasOptMissing =
      (kind.get("a") == "opt" and target.get("a") != "a" and (ra == "absent" or ra == "fb"))
        or (kind.get("b") == "opt" and target.get("b") != "b" and (rb == "absent" or rb == "fb"))
        or (kind.get("c") == "opt" and target.get("c") != "c" and (rc == "absent" or rc == "fb"))
        or (kind.get("a") == "opt" and target.get("a") == "a" and ra == "absent")
        or (kind.get("b") == "opt" and target.get("b") == "b" and rb == "absent")
        or (kind.get("c") == "opt" and target.get("c") == "c" and rc == "absent")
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
      fbKind' = fbKind,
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
    fbKind' = fbKind,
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
    nondet k = oneOf(KEYS)
    setFallbackLit(k),
    nondet k = oneOf(KEYS)
    setSelfRef(k),
    nondet limit = oneOf(Set(1, 2, 4))
    setBudget(limit),
    runResolve,
    idle,
  }

  val noPartialSuccess: bool =
    (phase == "resolved" implies (errKind == "none" and KEYS.forall(k =>
      resolvedKeys.get(k) == "top" or resolvedKeys.get(k) == "fb" or resolvedKeys.get(k) == "absent"
    )))
      and (phase == "error" implies (errKind != "none" and KEYS.forall(k => resolvedKeys.get(k) == "absent")))

  val cycleIffGraphCycle: bool =
    (phase == "resolved" implies not(hasRequiredCycle(kind, target, fbKind)))
      and ((phase == "error" and errKind != "budget") implies ((errKind == "cycle") == hasRequiredCycle(kind, target, fbKind)))

  val optionalMissingRemoves: bool =
    (phase == "resolved" implies KEYS.forall(k =>
      (kind.get(k) == "opt" and evalKey(k, kind, target, fbKind, "hocon") == "absent") implies resolvedKeys.get(k) == "absent"
    ))
      and ((phase == "error" and errKind == "unresolved") implies (
        evalKey("a", kind, target, fbKind, "hocon") == "unresolved"
          or evalKey("b", kind, target, fbKind, "hocon") == "unresolved"
          or evalKey("c", kind, target, fbKind, "hocon") == "unresolved"
      ))

  val mergeStackOrder: bool =
    phase == "resolved" implies KEYS.forall(k =>
      (kind.get(k) == "lit" implies resolvedKeys.get(k) == "top")
        and ((kind.get(k) == "absent" and fbKind.get(k) == "lit") implies resolvedKeys.get(k) == "fb")
        and ((kind.get(k) == "opt" and fbKind.get(k) == "lit" and evalKey(k, kind, target, fbKind, "hocon") == "fb")
          implies resolvedKeys.get(k) == "fb")
    )

  val selfRefReadsBelow: bool =
    (phase == "resolved" implies KEYS.forall(k =>
      ((kind.get(k) == "req" or kind.get(k) == "opt") and target.get(k) == k and fbKind.get(k) == "lit")
        implies resolvedKeys.get(k) == "fb"
    ))
      and ((phase == "error" and errKind == "cycle") implies hasRequiredCycle(kind, target, fbKind))

  val budgetBound: bool =
    stepsUsed >= 0 and stepsUsed <= budgetLimit

  val invariant: bool =
    noPartialSuccess and cycleIffGraphCycle and optionalMissingRemoves and mergeStackOrder and selfRefReadsBelow and budgetBound

  run resolvedChainTest =
    init
      .then(setLit("c"))
      .then(setReq("b", "c"))
      .then(setReq("a", "b"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "top" and resolvedKeys.get("b") == "top" and resolvedKeys.get("c") == "top")

  run optionalMissingRemovesTest =
    init
      .then(setOpt("a", "m"))
      .then(setLit("b"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "absent" and resolvedKeys.get("b") == "top")

  run mergeStackOrderTest =
    init
      .then(setFallbackLit("a"))
      .then(setLit("a"))
      .then(setFallbackLit("b"))
      .then(setOpt("b", "m"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "top" and resolvedKeys.get("b") == "fb")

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

  run selfReferenceSeesPriorValueTest =
    init
      .then(setFallbackLit("a"))
      .then(setReq("a", "a"))
      .then(runResolve)
      .expect(phase == "resolved" and resolvedKeys.get("a") == "fb")

  run budgetExceededTest =
    init
      .then(setBudget(1))
      .then(setLit("c"))
      .then(setReq("b", "c"))
      .then(setReq("a", "b"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "budget" and stepsUsed == 1)
}

// The proof by induction that `quint verify` checks. A trace starts in the
// first state or in any state that edits can lead to, and takes one step. The
// step leads to such a state again or to an outcome, and `invariant` holds
// before and after it. An outcome only takes `idle`, which changes nothing, so
// `invariant` holds after any number of steps.
module config_resolution_induction {
  import config_resolution as resolution

  // What `phase == "edit"` stands for: the starts below, and nothing else.
  val editing = all {
    resolution::rule == "hocon",
    resolution::KEYS.forall(k => all {
      resolution::kind.get(k).in(Set("absent", "lit", "req", "opt")),
      resolution::target.get(k).in(resolution::TARGETS.union(Set(""))),
      resolution::fbKind.get(k).in(Set("absent", "lit")),
      resolution::resolvedKeys.get(k) == "absent",
    }),
    resolution::budgetLimit.in(Set(1, 2, 4)),
    resolution::errKind == "none",
    resolution::stepsUsed == 0,
  }

  action anyEdit = {
    nondet kind = resolution::KEYS.setOfMaps(Set("absent", "lit", "req", "opt")).oneOf()
    nondet target = resolution::KEYS.setOfMaps(resolution::TARGETS.union(Set(""))).oneOf()
    nondet fbKind = resolution::KEYS.setOfMaps(Set("absent", "lit")).oneOf()
    nondet budgetLimit = Set(1, 2, 4).oneOf()
    all {
      resolution::rule' = "hocon",
      resolution::kind' = kind,
      resolution::target' = target,
      resolution::fbKind' = fbKind,
      resolution::budgetLimit' = budgetLimit,
      resolution::phase' = "edit",
      resolution::errKind' = "none",
      resolution::resolvedKeys' = resolution::emptyResolved,
      resolution::stepsUsed' = 0,
    }
  }

  action init = any {
    resolution::init,
    anyEdit,
  }

  action step = resolution::step

  val invariant = all {
    resolution::invariant,
    resolution::phase == "edit" implies editing,
  }
}
