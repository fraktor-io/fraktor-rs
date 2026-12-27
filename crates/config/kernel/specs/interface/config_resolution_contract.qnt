// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Contract for lazy HOCON `${path}` and `${?path}` substitution resolution with
// cycle detection, merge stacks, and expansion budgets (#1013 CFG-10, #1014 CFG-11).
//
// Behavioral reference: Lightbend `config` v1.4.9 (Apache-2.0, #974 exception):
// - `HOCON.md#substitutions`: required `${path}` fails when absent; optional
//   `${?path}` removes its field when absent; cycles without optional links fail.
// - `HOCON.md:714-717`: a cycle is a missing value for an optional link, so a cycle
//   that has one is never reported as a cycle.
// - `HOCON.md#duplicate-keys-and-object-merging`: merge stacks resolve in
//   definition order with the winning (last-defined) layer evaluated first.
// - `ConfigSubstitutionTest.scala`: `resolveMissingThrows`, `chainSubstitutions`,
//   `throwOnCycles`, `throwOnOptionalReferenceToNonOptionalCycle`,
//   `optionalLinkCyclesActLikeUndefined`.
// - `ConfigTest.scala`: `mergeOverrideObjectAndSubstitution`, `mergeHidesCycles`.
// - `docs/design/config-hocon-architecture.md` §5.3 and §5.6: bounded expansion
//   budget and total resolved-or-error outcome (`noPartialSuccess`).
// - `HOCON.md:625-628` and `ConfigTest.scala:1332-1360`
//   (`allowUnresolvedDoesAllowUnresolved`), with §5.3 of the design above: a
//   partial resolve leaves a substitution that it cannot resolve in place (#3178).
//
// `rule` is `"hocon"` for the contract. The other values break one rule each
// for negative control MBT replay.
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
  // The field that a partial resolve adds to the document, `name = ${start.x}` or
  // `name = ${?start.x}` (`kind`), and what the resolve leaves of it (`outcome`).
  var reference: str -> str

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

  // The mutant view of the graph in which `?` does not take a link out of a cycle.
  pure def withoutOptional(ks: str -> str): str -> str =
    KEYS.mapBy(k => if (ks.get(k) == "opt") "req" else ks.get(k))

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
        if (opt0) fallbackRes(k, fbs) else "cycle"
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
          if (opt1 and fbs.get(k1) == "lit") "top"
          else if (opt0) fallbackRes(k, fbs)
          else if (opt1) "unresolved"
          else "cycle"
        } else if (k2 == k1) {
          if (opt1) (if (fbs.get(k1) == "lit") "top" else omitOrUnres(opt0, k, fbs)) else "cycle"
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
            if (opt2 and fbs.get(k2) == "lit") "top"
            else if (opt1 and fbs.get(k1) == "lit") "top"
            else if (opt0) fallbackRes(k, fbs)
            else if (opt1 or opt2) "unresolved"
            else "cycle"
          } else if (k3 == k1) {
            if (opt2 and fbs.get(k2) == "lit") "top"
            else if (opt1 and fbs.get(k1) == "lit") "top"
            else if (opt1 or opt2) omitOrUnres(opt0, k, fbs)
            else "cycle"
          } else if (k3 == k2) {
            if (opt2) (if (fbs.get(k2) == "lit") "top" else if (opt1 and fbs.get(k1) == "lit") "top" else if (opt1) omitOrUnres(opt0, k, fbs) else "unresolved") else "cycle"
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

  // Whether the document gives `t` a value of any kind.
  pure def defined(t: str, ks: str -> str, fbs: str -> str): bool =
    t.in(KEYS) and (ks.get(t) != "absent" or fbs.get(t) == "lit")

  // Where a lookup of `x` below key `k` ends, or "next" when it goes on below the target of `k`.
  // No key holds an object, so `x` itself is never found. `again` is the end of a lookup that
  // comes back to `m`, the referring field.
  pure def hop(k: str, again: str, ks: str -> str, ts: str -> str, fbs: str -> str): str =
    if (not(ks.get(k).in(Set("req", "opt")))) "missing"
    else if (ts.get(k) == "m" and again != "") again
    else if (defined(ts.get(k), ks, fbs)) "next"
    else if (ks.get(k) == "req") "undefined"
    else "missing"

  // End of the lookup of `start.x`, written in the field `name`:
  // - "missing": nothing on the way is unresolvable, and there is no `x`. A way that closes at a
  //   cycle ends so as well: `partialWith` leaves out cycles of required links, so this cycle has an
  //   optional link, which finds nothing (`HOCON.md:714-717`).
  // - "undefined": a required substitution on the way names a key without a value.
  // - "loop": the way comes back to the field `name` itself, whose required reference has no value.
  // - "cycle": the way comes back to the field `name` over required substitutions only.
  pure def lookup(name: str, start: str, isOptional: bool, ks: str -> str, ts: str -> str, fbs: str -> str): str = {
    // Whether a link behind the first one is optional, on a way that comes back to `name`.
    val k1 = ts.get(start)
    val optionalBehind = k1.in(KEYS) and (ks.get(k1) == "opt" or (ts.get(k1).in(KEYS) and ks.get(ts.get(k1)) == "opt"))
    val again =
      if (name != "m") ""
      else if (isOptional) "missing"
      else if (ks.get(start) == "opt") "loop"
      else if (optionalBehind) "missing"
      else "cycle"
    val s0 = hop(start, again, ks, ts, fbs)
    if (s0 != "next") s0
    else if (k1 == start) "missing"
    else {
      val s1 = hop(k1, again, ks, ts, fbs)
      if (s1 != "next") s1
      else if (ts.get(k1).in(Set(start, k1))) "missing"
      else {
        val s2 = hop(ts.get(k1), again, ks, ts, fbs)
        if (s2 != "next") s2 else "missing"
      }
    }
  }

  pure def emptyResolved: str -> str =
    Map("a" -> "absent", "b" -> "absent", "c" -> "absent")

  action initWithBudget(r: str, limit: int): bool = all {
    rule' = r,
    kind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
    target' = Map("a" -> "", "b" -> "", "c" -> ""),
    fbKind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
    budgetLimit' = limit,
    phase' = "edit",
    errKind' = "none",
    resolvedKeys' = emptyResolved,
    stepsUsed' = 0,
    reference' = Map("name" -> "", "start" -> "", "kind" -> "", "outcome" -> ""),
  }

  action initWith(r: str): bool = initWithBudget(r, 4)

  action init = initWith("hocon")
  // Start of the `stepLinks` walks, with a budget that covers every graph of three links.
  action initLinks = initWithBudget("hocon", 9)
  // Mutant 1: skips cycle reporting and misclassifies required cycles as unresolved.
  action initSkipCycleCheck = initWith("skipCycleCheck")
  // Mutant 2: fails resolution on missing optional substitutions instead of omitting them.
  action initOptionalMissingFails = initWith("optionalMissingFails")
  // Mutant 3: evaluates fallback layer before top layer in merge stacks.
  action initReverseMergeOrder = initWith("reverseMergeOrder")
  // Mutant 6: still reports a cycle when an optional link has dropped out of it.
  action initOptionalLinkKeepsCycle = initWithBudget("optionalLinkKeepsCycle", 9)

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
    reference' = reference,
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
    reference' = reference,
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
    reference' = reference,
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
    reference' = reference,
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
    reference' = reference,
  }

  action runResolve: bool = {
    val ra = evalKey("a", kind, target, fbKind, rule)
    val rb = evalKey("b", kind, target, fbKind, rule)
    val rc = evalKey("c", kind, target, fbKind, rule)
    val cost = totalCost(kind, target)
    val hasUnres = ra == "unresolved" or rb == "unresolved" or rc == "unresolved"
    val hasCyc =
      if (rule == "reverseMergeOrder") hasRequiredCycleRev(kind, target, fbKind)
      else if (rule == "optionalLinkKeepsCycle" and hasUnres) hasRequiredCycle(withoutOptional(kind), target)
      else hasRequiredCycle(kind, target)
    val hasOptMissing =
      (kind.get("a") == "opt" and (ra == "absent" or ra == "fb"))
        or (kind.get("b") == "opt" and (rb == "absent" or rb == "fb"))
        or (kind.get("c") == "opt" and (rc == "absent" or rc == "fb"))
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
      reference' = reference,
      phase' = if (nextErr == "none") "resolved" else "error",
      errKind' = nextErr,
      resolvedKeys' = if (nextErr == "none") Map("a" -> ra, "b" -> rb, "c" -> rc) else emptyResolved,
    }
  }

  // Partial resolve of the document with one more field, `name = ${start.x}`. The field `m` closes
  // a way through every key that refers to `m`; nothing refers to `r`. Not covered here: documents
  // with a required cycle, and ways that end in "cycle". The mutant values of `rule` belong to `runResolve`. `brokenEnd` is the end that a
  // mutant answers wrongly.
  action partialWith(name: str, start: str, k: str, brokenEnd: str): bool = {
    val end = lookup(name, start, k == "opt", kind, target, fbKind)
    val grows = end == "loop" and brokenEnd == "loop"
    val outcome =
      if (grows) "none"
      else if (end == "undefined" and brokenEnd == "undefined") "rewritten"
      else if (end == "missing" and k == "opt") "omitted"
      else "asWritten"
    all {
      phase == "edit",
      rule == "hocon",
      end != "cycle",
      not(hasRequiredCycle(kind, target)),
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      phase' = if (grows) "error" else "partial",
      errKind' = if (grows) "badPath" else "none",
      resolvedKeys' = resolvedKeys,
      stepsUsed' = stepsUsed,
      reference' = Map("name" -> name, "start" -> start, "kind" -> k, "outcome" -> outcome),
    }
  }

  action runPartial(name: str, start: str, k: str): bool = partialWith(name, start, k, "")
  // Mutant 4: joins the path without a value and `x` into a new reference (#3178).
  action runPartialRewriting(name: str, start: str, k: str): bool = partialWith(name, start, k, "undefined")
  // Mutant 5: does the same on a way that comes back, until the path is too long (#3178).
  action runPartialGrowing(name: str, start: str, k: str): bool = partialWith(name, start, k, "loop")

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
    reference' = reference,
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
    nondet limit = oneOf(Set(1, 2, 4))
    setBudget(limit),
    runResolve,
    nondet name = oneOf(Set("r", "m"))
    nondet start = oneOf(KEYS)
    nondet refKind = oneOf(Set("req", "opt"))
    runPartial(name, start, refKind),
    idle,
  }

  // Walks of references that end in one mutant action, for the negative controls.
  action stepRewriting = any {
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setReq(k, t),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setOpt(k, t),
    nondet name = oneOf(Set("r", "m"))
    nondet start = oneOf(KEYS)
    nondet refKind = oneOf(Set("req", "opt"))
    runPartialRewriting(name, start, refKind),
    idle,
  }
  action stepGrowing = any {
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setReq(k, t),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(TARGETS)
    setOpt(k, t),
    nondet name = oneOf(Set("r", "m"))
    nondet start = oneOf(KEYS)
    nondet refKind = oneOf(Set("req", "opt"))
    runPartialGrowing(name, start, refKind),
    idle,
  }

  // Walks over links between the keys only, which close cycles far more often than `step` does.
  // A document with a cycle of required links is left to `step`: it can have a missing value as
  // well, and HOCON.md does not say which of the two errors comes first.
  action stepLinks = any {
    nondet k = oneOf(KEYS)
    nondet t = oneOf(KEYS)
    setReq(k, t),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(KEYS)
    setOpt(k, t),
    all { not(hasRequiredCycle(kind, target)), runResolve },
    nondet start = oneOf(KEYS)
    nondet refKind = oneOf(Set("req", "opt"))
    runPartial("r", start, refKind),
    idle,
  }

  val noPartialSuccess: bool =
    (phase == "resolved" implies (errKind == "none" and KEYS.forall(k =>
      resolvedKeys.get(k) == "top" or resolvedKeys.get(k) == "fb" or resolvedKeys.get(k) == "absent"
    )))
      and (phase == "error" implies (errKind != "none" and KEYS.forall(k => resolvedKeys.get(k) == "absent")))

  val cycleIffGraphCycle: bool =
    (phase == "resolved" implies not(hasRequiredCycle(kind, target)))
      and ((phase == "error" and errKind != "budget") implies ((errKind == "cycle") == hasRequiredCycle(kind, target)))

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

  val budgetBound: bool =
    stepsUsed >= 0 and stepsUsed <= budgetLimit

  // A partial resolve never makes a path of its own: the field keeps its reference as written, or
  // an optional one is removed. It stays when its start needs a key without a value.
  val partialKeepsReference: bool = {
    val start = reference.get("start")
    errKind != "badPath" and (phase == "partial" implies and {
      reference.get("outcome").in(Set("asWritten", "omitted")),
      reference.get("kind") == "req" implies reference.get("outcome") == "asWritten",
      (reference.get("name") == "r" and kind.get(start) == "req" and not(defined(target.get(start), kind, fbKind)))
        implies reference.get("outcome") == "asWritten",
    })
  }

  val invariant: bool =
    noPartialSuccess and cycleIffGraphCycle and optionalMissingRemoves and mergeStackOrder and budgetBound
      and partialKeepsReference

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

  run mixedLinkCycleUnresolvedTest =
    init
      .then(setReq("a", "b"))
      .then(setOpt("b", "c"))
      .then(setReq("c", "a"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "unresolved")

  run budgetExceededTest =
    init
      .then(setBudget(1))
      .then(setLit("c"))
      .then(setReq("b", "c"))
      .then(setReq("a", "b"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "budget" and stepsUsed == 1)

  // `a = ${m}`, `b = ${?a}`, `r = ${?b.x}`: `m` has no value, so `r` stays, though it is optional.
  run partialKeepsReferenceBelowUndefinedTest =
    init
      .then(setReq("a", "m"))
      .then(setOpt("b", "a"))
      .then(runPartial("r", "b", "opt"))
      .expect(phase == "partial" and reference.get("outcome") == "asWritten" and partialKeepsReference)

  // `a = ${?b}`, `b = ${m}`, `m = ${a.x}`: the way comes back to `a.x`, which has no value.
  run partialKeepsReferenceOnLoopTest =
    init
      .then(setOpt("a", "b"))
      .then(setReq("b", "m"))
      .then(runPartial("m", "a", "req"))
      .expect(phase == "partial" and reference.get("outcome") == "asWritten" and partialKeepsReference)

  // `b` is a string, so `a.x` has no value and nothing is left to resolve.
  run partialOmitsOptionalBelowStringTest =
    init
      .then(setLit("b"))
      .then(setReq("a", "b"))
      .then(runPartial("r", "a", "opt"))
      .expect(phase == "partial" and reference.get("outcome") == "omitted" and partialKeepsReference)

  // `a = ${b}`, `b = ${?c}`, `c = ${a}`, `r = ${a.x}`: the optional link of the cycle finds nothing.
  run partialKeepsReferenceIntoMixedCycleTest =
    init
      .then(setReq("a", "b"))
      .then(setOpt("b", "c"))
      .then(setReq("c", "a"))
      .then(runPartial("r", "a", "req"))
      .expect(phase == "partial" and reference.get("outcome") == "asWritten" and partialKeepsReference)

  run partialRewritingBreaksRuleTest =
    init
      .then(setReq("a", "m"))
      .then(runPartialRewriting("r", "a", "req"))
      .expect(reference.get("outcome") == "rewritten" and not(partialKeepsReference))

  run partialGrowingBreaksRuleTest =
    init
      .then(setOpt("a", "m"))
      .then(runPartialGrowing("m", "a", "req"))
      .expect(errKind == "badPath" and not(partialKeepsReference))
}

// The proof that `quint verify` runs: `invariant` holds after one step from any document that is
// still being edited. Edits lead from such a document to another one, every other step but `idle`
// ends the run, and `idle` changes nothing, so one step covers runs of every length.
module config_resolution_induction {
  import config_resolution as model

  pure val KINDS: Set[str] = Set("absent", "lit", "req", "opt")
  pure val NO_REFERENCE: str -> str = Map("name" -> "", "start" -> "", "kind" -> "", "outcome" -> "")

  // Only a key that is a substitution has a target.
  pure def targetsFit(ks: str -> str, ts: str -> str): bool =
    model::KEYS.forall(k => (ts.get(k) == "") == ks.get(k).in(Set("absent", "lit")))

  action anyDocument = {
    nondet ks = model::KEYS.setOfMaps(KINDS).oneOf()
    nondet ts = model::KEYS.setOfMaps(model::TARGETS.union(Set(""))).oneOf()
    nondet fbs = model::KEYS.setOfMaps(Set("absent", "lit")).oneOf()
    nondet limit = Set(1, 2, 4).oneOf()
    all {
      targetsFit(ks, ts),
      model::rule' = "hocon",
      model::kind' = ks,
      model::target' = ts,
      model::fbKind' = fbs,
      model::budgetLimit' = limit,
      model::phase' = "edit",
      model::errKind' = "none",
      model::resolvedKeys' = model::emptyResolved,
      model::stepsUsed' = 0,
      model::reference' = NO_REFERENCE,
    }
  }

  action init = any { model::init, anyDocument }
  action step = model::step

  // Every state that is still being edited is one that `anyDocument` can choose.
  val editsStayDocuments: bool = model::phase == "edit" implies and {
    model::rule == "hocon",
    model::KEYS.forall(k => and {
      model::kind.get(k).in(KINDS),
      model::target.get(k).in(model::TARGETS.union(Set(""))),
      model::fbKind.get(k).in(Set("absent", "lit")),
    }),
    targetsFit(model::kind, model::target),
    model::budgetLimit.in(Set(1, 2, 4)),
    model::errKind == "none",
    model::resolvedKeys == model::emptyResolved,
    model::stepsUsed == 0,
    model::reference == NO_REFERENCE,
  }

  val inductive: bool = model::invariant and editsStayDocuments
}
