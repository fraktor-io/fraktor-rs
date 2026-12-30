// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Contract for lazy HOCON `${path}` and `${?path}` substitution resolution with
// cycle detection, merge stacks, self-references, and expansion budgets (#1013 CFG-10,
// #1014 CFG-11, #1015 CFG-12, #1016 CFG-13), the lists around a reference (#3501), the
// path of a reference that goes on into a child (#3512), the entries of a referenced object (#3513), the merge
// stack that a self-reference reads to its end (#3531), the appends that a reference copies into another field
// (#3541), the values that a lookup hands on whole (#3568), and the fallback to environment variables (#1018 CFG-15).
//
// Behavioral reference: Lightbend `config` v1.4.9 (Apache-2.0, #974 exception):
// - `HOCON.md#substitutions`: required `${path}` fails when absent; optional
//   `${?path}` removes its field when absent; cycles without optional links fail.
// - `HOCON.md:714-717,849-853`: a cycle is a missing value for the optional link that closes it.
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
// - `HOCON.md#the--field-separator` (`:719-736`): `x += n` is `x = ${?x} [n]`.
// - `HOCON.md:684-694,790-825,845-853`: a self-reference can name a descendant, but a lookup
//   inside an object reads the final child, including a child that the object itself supplies.
// - `HOCON.md:684-691`: a list with a substitution inside it is not self-referential, so its elements
//   read the final value of a field. `HOCON.md:671-675,719-736`: `a = ${?a} [b]` is self-referential as a
//   whole, so the list in it looks back with its field. The published jar looks back from a referenced
//   list as well, and this contract follows the text. It does so for a referenced object, too.
// - `HOCON.md:684-691,800-825`: `${a.k.z}` names another field than `a`. On the way it goes through the layers of `a`,
//   and an object with a reference inside it is not self-referential, so the reference at `a.k` reads final values.
//   `HOCON.md:669-678`: the field that is being evaluated stays self-referential on every way through other fields.
// - `HOCON.md:669-678,745-761`: with `a = ${b}`, the entry `b.l` is the value of the field `a.l`, so `${a.l}` in it is a
//   self-reference and resolves to the overridden value of `a.l`. The entry is no object and no list, so
//   `HOCON.md:684-691` does not exclude it. With `0 = ${b.l}, a = ${b} {m = 1}`, the lookup of `${?a.l}` in `b.l`
//   needs the whole concatenation. The required `${b}` closes the cycle, with or without a lower `a.l`, as observed
//   on the published config 1.4.9 jar (`HOCON.md:331-346,714-717,849-853`).
// - `HOCON.md:738-746`: the self-reference in `a = ${a}` refers to the overridden field `a`, so it reads the lower layers
//   of `a` and of no other field. `HOCON.md:197-205,398-399`: a field on the way there, `b.x.z = 3, b = ${a}`, still
//   merges with its own layers, and `b = {x.z = 3} ${a}` with the object before the reference. The published jar gives
//   the same values for every document of `runStacks`.
// - `HOCON.md:398-399,719-736,745-748`: in `a = {k += 2} ${a}`, the second object wins for the list `k`. Its
//   `a.k += 1` reads only the earlier definition of `a`. The first object's append is not a layer of that definition.
// - `HOCON.md:719-736`: `c.x.k += 1` is `c.x.k = ${?c.x.k} [1]`. `HOCON.md:669-678,738-746`: its reference is a
//   self-reference of `c.x.k` alone, so it reads the lower layers of that field, also when `a = ${c}` copies the append.
//   Read as a reference of `a`, it would have the final value of `c.x.k`, with the element in it already. The published
//   jar gives the same values for every document of `runCopies`.
// - `HOCON.md:738-756`: `b = ${b}` has the value of the overridden `b` and adds nothing, so an append in that value is not
//   evaluated again. `HOCON.md:669-678`: `${a}` in another field, read while `a` is evaluated, has all that stands below
//   the current layer of `a`. The field that reads it gets a whole value, and none of its own lower layers belongs to it.
//   `HOCON.md:669-694,849-853`: a cycle leads from a field back to it through a reference. An entry that a partial
//   resolve wrote inside a field has the path of that field, and is reached through none. The published jar gives the
//   same values for every document of `runWholeValue`.
// - `HOCON.md#self-referential-substitutions` (`:653-717`), `:738-761` and `:849-853`: a
//   reference to the field that is being evaluated reads the layers below the current
//   one, also when it is reached through another field. With nothing below, an optional
//   reference is missing and a required one fails. The document leaves open what the
//   other field keeps. The values here were observed on the published `config` 1.4.9
//   jar: all documents of three keys, and all stacks of the field `x` up to four layers.
// - `HOCON.md:614-622,1534-1554`: a substitution that the tree has no value for reads the
//   environment variable of that name. A value in the tree hides the variable, and so does `null`.
// - `HOCON.md:893-915`: `${NAME[]}` reads `NAME_0`, `NAME_1`, ... up to the first one that is not set.
// - `ConfigSubstitutionTest.scala`: `fallbackToEnv`, `noFallbackToEnvIfValuesAreNull`,
//   `resolveListFromEnvVars`, `throwWhenEnvNotFound`. `ConfigTest.scala`: `envVariableListExpansion`,
//   `envVariableListExpansionRequiredUndefined`. The document leaves open that the variables `n` and
//   `n.k` make an object, that a top-level field without a value hides the variable, and that `null`
//   above the key does not. The published jar also distinguishes a literal dot in a key from a path.
// - `HOCON.md:625-628,714-717,902,1536-1539` and published 1.4.9 jar observations: a reference
//   first read after its parent dropped the child sees a missing path. A lookup made while the parent
//   still holds the definition keeps that binding, including a self-reference. With reader `r`, the
//   jar visits `p` before `r` and `n` after it. With reader `a`, the order of `p` and `a` reverses
//   as the root grows from 12 to 13 fields.
// - `HOCON.md:893-915` leaves open when a nested field that comes to nothing stops hiding its variable (#3527). On the
//   published 1.4.9 jar, the object around the field no longer has it once it is resolved, wherever the object came
//   from, and the first reader of the path settles the answer for the later ones. A reference that is an operand of a
//   merge layer, and all that it leads to, neither settles the path nor obeys it, but a list written in the layer does.
//   An object that replaced another value never hides a variable that way. The jar gives the same values for every
//   document of `OMISSIONS`.
// - `HOCON.md:714-717,849-853`: only an optional reference may treat a cycle as an omission. For a required
//   self-reference in a replacing object the contract follows this rule. The published 1.4.9 jar reads the variable
//   in this case.
//
// `x` is a field that is built by appending, and `y = [8], y = ${?x} [9]` reads it.
// `y` has a layer of its own, so a reference through it crosses two merge stacks.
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
  // `name = ${?start.x}` (`kind`), and what the resolve leaves of it (`outcome`). For `runList`, `name` is one
  // of `CONTAINERS`, and `outcome` is what the reference `${start}` or `${?start}` inside reads. For `runPath`, `name`
  // is one of `READERS`, and `outcome` is what its path reads. For `runEntry`, `name` is one of `SHAPES`, `start` is the
  // entry that `0 = ${start}` reads before all others, or "" without such a field, and `outcome` is "value" or "cycle".
  // For `runStacks`, `name` is one of `ROUTES`, and `start` is the field that reads the path. For `runCopies`, `name` is
  // one of `COPIES`, `start` is the field that reads `a.x`, or "" without such a field, and `outcome` is "value" or
  // "cycle". For `runWholeValue`, `name` is one of `WHOLE_VALUES`, `start` is the field that reads the value, or "", and
  // `outcome` is "value", "wrongType" or "cycle".
  // For `runEnvironment`, `name` is one of `TREES` or `PROBES`, `start` one of `VARIABLES`, and `kind` one of `FORMS`.
  var reference: str -> str
  // The layers of `x`, the lowest first: "base" is `x = [n]`, "append" is `x += n`, and
  // "through" is `x = ${?y} [n]`, where `n` is the place of the layer from 1 on.
  var layers: List[str]
  // The elements of `x` and `y` once the document is resolved. For `runEntry`, those of `a.l` and `b.l`. For
  // `runStacks`, `xs` has the elements that the path reads. For `runConflictingAppend`, `layers` builds the earlier
  // `a.k`, `ys` holds the competing append in the first object, and `xs` is what `0 = ${a.k}` reads. For
  // `runCopies`, `xs` has the elements of the copy, and `ys` those of the field that the append is written in.
  // `runWholeValue` says what they hold for each document.
  var xs: List[int]
  var ys: List[int]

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

  // The key at which the evaluation of `k` enters a cycle of required links, or "" when it meets none.
  pure def entryOf(k: str, ks: str -> str, ts: str -> str): str = {
    pure def linked(from: str): str = if (from.in(KEYS) and ks.get(from).in(Set("req", "opt"))) ts.get(from) else ""
    val k1 = linked(k)
    val k2 = linked(k1)
    if (inReqCycle(k, ks, ts)) k
    else if (k1.in(KEYS) and inReqCycle(k1, ks, ts)) k1
    else if (k2.in(KEYS) and inReqCycle(k2, ks, ts)) k2
    else ""
  }

  // Whether a cycle of required links stays one. The key where it is entered first is the one that looks back, so the
  // cycle breaks when that key has a layer below its reference.
  pure def hasUnbreakableCycle(ks: str -> str, ts: str -> str, fbs: str -> str): bool = {
    val ea = entryOf("a", ks, ts)
    val eb = entryOf("b", ks, ts)
    val ec = entryOf("c", ks, ts)
    pure def isOnCycleOf(e: str, known: str): bool =
      known != "" and Set(known, reqNext(known, ks, ts), reqNext(reqNext(known, ks, ts), ks, ts)).contains(e)
    pure def isStuck(e: str): bool = e != "" and fbs.get(e) != "lit"
    or {
      isStuck(ea),
      isStuck(eb) and not(isOnCycleOf(eb, ea)),
      isStuck(ec) and not(isOnCycleOf(ec, ea)) and not(isOnCycleOf(ec, eb)),
    }
  }

  // The mutant view of the graph in which `?` does not take a link out of a cycle.
  pure def withoutOptional(ks: str -> str): str -> str =
    KEYS.mapBy(k => if (ks.get(k) == "opt") "req" else ks.get(k))

  // What evaluating a field gives. `value` is "top_<k>" or "fb_<k>" for the literal of field `k`,
  // "absent", "unresolved", or "cycle". `cut` is the lowest place on the way to it whose field was
  // read while it was being evaluated: the cycle that failed, or the reason of an omission. `known`
  // has the fields whose value is final.
  type Outcome = { value: str, cut: int, steps: int, known: str -> str }

  // Above every place of a chain of three keys.
  pure val NO_CUT: int = 9

  pure val TOP_OF: str -> str = Map("a" -> "top_a", "b" -> "top_b", "c" -> "top_c")
  pure val FB_OF: str -> str = Map("a" -> "fb_a", "b" -> "fb_b", "c" -> "fb_c")

  pure def fallbackValue(k: str, fbs: str -> str): str =
    if (fbs.get(k) == "lit") FB_OF.get(k) else "absent"

  // A reference to the field `t`, which is being evaluated at `place`. It reads the layer below. With nothing there,
  // an optional reference is missing, and a required one closes a cycle that cannot be broken.
  pure def lookBack(t: str, opt: bool, place: int, fbs: str -> str, r: str, found: Outcome): Outcome =
    if (fbs.get(t) == "lit" and r != "selfReferenceReadsCurrentValue") { ...found, value: FB_OF.get(t) }
    else { ...found, value: if (opt) "absent" else "cycle", cut: place }

  // Field `k` at `place`, whose winning layer is a reference that gave `found`. An optional
  // reference on a cycle that failed counts as undefined. A value is kept for later references,
  // and so is an omission that no field above it caused.
  pure def settle(k: str, opt: bool, place: int, fbs: str -> str, found: Outcome): Outcome = {
    val steps = found.steps + 1
    val isCaught = found.value == "cycle" and opt and place >= found.cut
    if (found.value == "unresolved" or (found.value == "cycle" and not(isCaught))) {
      { ...found, steps: steps }
    } else {
      val isMissing = isCaught or found.value == "absent"
      val value = if (not(isMissing)) found.value else if (opt) fallbackValue(k, fbs) else "unresolved"
      val cutAt = if (isCaught) NO_CUT else found.cut
      val isFinal = cutAt >= place
      {
        value: value,
        cut: if (isFinal) NO_CUT else cutAt,
        steps: steps,
        known: if (value != "unresolved" and (isFinal or value != "absent")) found.known.set(k, value) else found.known,
      }
    }
  }

  pure def isLeaf(k: str, ks: str -> str, fbs: str -> str, r: str): bool =
    ks.get(k) == "absent" or ks.get(k) == "lit" or (r == "reverseMergeOrder" and fbs.get(k) == "lit")

  pure def leaf(k: str, ks: str -> str, fbs: str -> str, r: str, found: Outcome): Outcome =
    if (ks.get(k) == "lit" and not(r == "reverseMergeOrder" and fbs.get(k) == "lit")) { ...found, value: TOP_OF.get(k) }
    else { ...found, value: fallbackValue(k, fbs) }

  // `k2`, reached from `k0` through `k1`. Three keys leave no fourth one.
  pure def evalThird(
    k0: str, k1: str, k2: str, ks: str -> str, ts: str -> str, fbs: str -> str, r: str, before: Outcome
  ): Outcome =
    if (isLeaf(k2, ks, fbs, r)) leaf(k2, ks, fbs, r, before)
    else {
      val t = ts.get(k2)
      val opt = ks.get(k2) == "opt"
      val found =
        if (not(t.in(KEYS))) { ...before, value: "absent" }
        else if (before.known.get(t) != "") { ...before, value: before.known.get(t) }
        else lookBack(t, opt, if (t == k0) 0 else if (t == k1) 1 else 2, fbs, r, before)
      settle(k2, opt, 2, fbs, found)
    }

  // `k1`, reached from `k0`.
  pure def evalSecond(
    k0: str, k1: str, ks: str -> str, ts: str -> str, fbs: str -> str, r: str, before: Outcome
  ): Outcome =
    if (isLeaf(k1, ks, fbs, r)) leaf(k1, ks, fbs, r, before)
    else {
      val t = ts.get(k1)
      val opt = ks.get(k1) == "opt"
      val found =
        if (not(t.in(KEYS))) { ...before, value: "absent" }
        else if (before.known.get(t) != "") { ...before, value: before.known.get(t) }
        else if (t == k0 or t == k1) lookBack(t, opt, if (t == k0) 0 else 1, fbs, r, before)
        else evalThird(k0, k1, t, ks, ts, fbs, r, before)
      settle(k1, opt, 1, fbs, found)
    }

  // Resolves the key `k` of the document, after the keys that `before` knows.
  pure def evalKey(
    k: str, ks: str -> str, ts: str -> str, fbs: str -> str, r: str, before: Outcome
  ): Outcome =
    if (before.value == "unresolved" or before.value == "cycle") before
    else if (before.known.get(k) != "") { ...before, value: before.known.get(k) }
    else if (isLeaf(k, ks, fbs, r)) leaf(k, ks, fbs, r, before)
    else {
      val t = ts.get(k)
      val opt = ks.get(k) == "opt"
      val found =
        if (not(t.in(KEYS))) { ...before, value: "absent" }
        else if (before.known.get(t) != "") { ...before, value: before.known.get(t) }
        else if (t == k) lookBack(t, opt, 0, fbs, r, before)
        else evalSecond(k, t, ks, ts, fbs, r, before)
      settle(k, opt, 0, fbs, found)
    }

  pure val nothingKnown: Outcome =
    { value: "absent", cut: NO_CUT, steps: 0, known: Map("a" -> "", "b" -> "", "c" -> "") }

  // Which literal a key resolved to: its own top one, its own fallback, or another key's.
  // A replay sees only whether the value is the own fallback, so every other one is "top".
  pure def shown(k: str, value: str): str =
    if (value == "absent") "absent" else if (value == FB_OF.get(k)) "fb" else "top"

  // Appending. `overBase` counts the layers from the last "base" on, since that one hides the
  // layers below it, and one more for the merge stack of `y` when a layer reads through it.
  type Stack = { elements: List[int], through: List[int], isRead: bool, place: int, overBase: int }

  pure val emptyStack: Stack = { elements: [], through: [], isRead: false, place: 1, overBase: 0 }

  pure val DEPTH_LIMIT: int = 4
  pure val MAX_LAYERS: int = 4
  pure val Y_ELEMENT: int = 9
  // A walk of the fields `x` and `y` alone goes on until it has this many layers, so that it reaches the limit. A later
  // "base" makes the shorter stacks.
  pure val WALKED_LAYERS: int = 4

  pure def putLayer(below: Stack, layer: str, r: str): Stack = {
    val n = below.place
    val seen = if (r == "appendDropsBelow") [] else below.elements
    if (layer == "base") { elements: [n], through: [], isRead: false, place: n + 1, overBase: 1 }
    else if (layer == "append") {
      ...below, elements: seen.append(n), place: n + 1, overBase: below.overBase + 1
    } else {
      val y = if (r == "innermostLookBack") [Y_ELEMENT] else seen.append(Y_ELEMENT)
      { elements: y.append(n), through: y, isRead: true, place: n + 1, overBase: below.overBase + 1 }
    }
  }

  pure def stackOf(ls: List[str], r: str): Stack =
    ls.foldl(emptyStack, (below, layer) => putLayer(below, layer, r))

  pure def readsThrough(ls: List[str]): bool = ls.indices().exists(i => ls[i] == "through")

  // One layer alone is no merge stack.
  pure def isTooDeep(stack: Stack): bool =
    stack.overBase > 1 and stack.overBase + (if (stack.isRead) 1 else 0) > DEPTH_LIMIT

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

  action initWithBudget(r: str, limit: int, start: str): bool = all {
    rule' = r,
    kind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
    target' = Map("a" -> "", "b" -> "", "c" -> ""),
    fbKind' = Map("a" -> "absent", "b" -> "absent", "c" -> "absent"),
    budgetLimit' = limit,
    phase' = start,
    errKind' = "none",
    resolvedKeys' = emptyResolved,
    stepsUsed' = 0,
    reference' = Map("name" -> "", "start" -> "", "kind" -> "", "outcome" -> ""),
    layers' = [],
    xs' = [],
    ys' = [],
  }

  action initWith(r: str, start: str): bool = initWithBudget(r, 5, start)

  action init = initWith("hocon", "edit")
  // Start of the `stepLinks` walks, with a budget that covers every graph of three links.
  action initLinks = initWithBudget("hocon", 9, "edit")
  // Mutant 1: skips cycle reporting and misclassifies required cycles as unresolved.
  action initSkipCycleCheck = initWith("skipCycleCheck", "edit")
  // Mutant 2: fails resolution on missing optional substitutions instead of omitting them.
  action initOptionalMissingFails = initWith("optionalMissingFails", "edit")
  // Mutant 3: evaluates fallback layer before top layer in merge stacks.
  action initReverseMergeOrder = initWith("reverseMergeOrder", "edit")

  // Documents that have the fields `x` and `y` alone.
  action initAppend = initWith("hocon", "layers")
  // Mutant 4: `+=` replaces what stands below it.
  action initAppendDropsBelow = initWith("appendDropsBelow", "layers")
  // Mutant 5: only the innermost merge stack is looked at, so a reference through `y` misses the layers of `x`.
  action initInnermostLookBack = initWith("innermostLookBack", "layers")
  // Mutant 6: a merge stack may be of any depth.
  action initNoDepthLimit = initWith("noDepthLimit", "layers")

  // Mutant 9: still reports a cycle when an optional link has dropped out of it.
  action initOptionalLinkKeepsCycle = initWithBudget("optionalLinkKeepsCycle", 9, "edit")

  // Mutant 10: a self-reference reads the current value of its field instead of the layers below it.
  action initSelfReferenceReadsCurrentValue = initWith("selfReferenceReadsCurrentValue", "edit")

  // Mutant 11: a child of a referenced object inherits its caller's look-back window.
  action initChildLooksBack = initWith("childLooksBack", "edit")

  // Mutant 12: the elements of a referenced list inherit their caller's look-back window.
  action initListLooksBack = initWith("listLooksBack", "edit")

  // Mutant 13: the list of `a = ${?a} [b]` does not look back with its field.
  action initOwnListReadsFinal = initWith("ownListReadsFinal", "edit")

  // Mutant 14: a path looks back from the layers that it has left for a child.
  action initPathLooksBack = initWith("pathLooksBack", "edit")

  // Mutant 15: a path also hides the layers of the field that is being evaluated.
  action initPathForgetsField = initWith("pathForgetsField", "edit")

  // Mutant 16: an entry of a referenced object is evaluated once more as the lower value of itself.
  action initEntryAppendsTwice = initWith("entryAppendsTwice", "edit")

  // Mutant 17: an entry of a referenced object loses the lower value of the field that it is the value of.
  action initEntryLosesBelow = initWith("entryLosesBelow", "edit")

  // Mutant 18: a self-reference ends the merge stacks of the other fields on the way to it, too.
  action initExhaustionLeaks = initWith("exhaustionLeaks", "edit")

  // Mutant 19: a self-reference does not end its own merge stack, which adds its lower layers once more.
  action initExhaustionIgnored = initWith("exhaustionIgnored", "edit")

  // Mutant 20: the append in the completed value reads the other object's append as its own lower layer.
  action initAppendReadsSibling = initWith("appendReadsSibling", "edit")

  // Mutant 21: a copied append reads the final value of its field instead of the layers below it.
  action initCopyReadsFinal = initWith("copyReadsFinal", "edit")

  // Mutant 22: a lookup adds the lower layers of its field once more, although it has found them already.
  action initLayersReadTwice = initWith("layersReadTwice", "edit")

  // Mutant 23: a variable of the environment wins over what the tree has at the path.
  action initEnvShadowsTree = initWith("envShadowsTree", "edit")

  // Mutant 24: a removed child still blocks a reference first read after its parent resolved.
  action initOmissionHidesEnv = initWith("omissionHidesEnv", "edit")

  // Mutant 25: a reference of a field to its own overridden value evaluates an append in that value once more.
  action initIdentityAppendsTwice = initWith("identityAppendsTwice", "edit")

  // Mutant 26: a value that was read to its end still merges with the lower layers of the field that reads it.
  action initOuterStackLeaks = initWith("outerStackLeaks", "edit")

  // Mutant 27: an entry inside a field closes a cycle when it has the path of that field, without any reference.
  action initCopyClosesCycle = initWith("copyClosesCycle", "edit")

  // Mutant 28: the optional entry lookup hides a cycle at a required operand of the concatenation.
  action initEntryDropsRequired = initWith("entryDropsRequired", "edit")

  // Mutant 29: an omitted child blocks every later reference once anything has evaluated it, in whatever place. This is
  // what the kernel did before #3527.
  action initOmissionSticks = initWith("omissionSticks", "edit")

  // Mutant 30: a reference does not learn what the first reader of its path was told.
  action initFirstReaderForgotten = initWith("firstReaderForgotten", "edit")

  // Mutant 31: an object that replaced another value hides the variable of a child without a value.
  action initReplacedObjectHides = initWith("replacedObjectHides", "edit")

  // Mutant 32: a list in a merge layer takes no part either, like a reference that stands in the layer itself.
  action initLayerListApart = initWith("layerListApart", "edit")

  // Mutant 33: a required cycle counts as an omitted child and the variable supplies its value.
  action initEnvMasksCycle = initWith("envMasksCycle", "edit")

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
    layers' = layers,
    xs' = xs,
    ys' = ys,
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
    layers' = layers,
    xs' = xs,
    ys' = ys,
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
    layers' = layers,
    xs' = xs,
    ys' = ys,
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
    layers' = layers,
    xs' = xs,
    ys' = ys,
  }

  action setBudget(limit: int): bool = all {
    phase == "edit",
    limit.in(Set(1, 2, 5)),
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
    layers' = layers,
    xs' = xs,
    ys' = ys,
  }

  // The next layer of `x`. One layer at most reads through `y`.
  action addLayer(layer: str): bool = all {
    phase.in(Set("edit", "layers")),
    layers.length() < MAX_LAYERS,
    not(layer == "through" and readsThrough(layers)),
    layers' = layers.append(layer),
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
    xs' = xs,
    ys' = ys,
  }

  action runResolve: bool = {
    val ra = evalKey("a", kind, target, fbKind, rule, nothingKnown)
    val rb = evalKey("b", kind, target, fbKind, rule, ra)
    val rc = evalKey("c", kind, target, fbKind, rule, rb)
    val stack = stackOf(layers, rule)
    val hasOptMissing =
      (kind.get("a") == "opt" and shown("a", ra.value) != "top")
        or (kind.get("b") == "opt" and shown("b", rb.value) != "top")
        or (kind.get("c") == "opt" and shown("c", rc.value) != "top")
    val overBudget = rc.steps > budgetLimit
    val nextErr =
      if (rc.value == "cycle") {
        if (rule == "skipCycleCheck") "unresolved" else "cycle"
      } else if (rc.value == "unresolved") {
        if (rule == "optionalLinkKeepsCycle" and hasRequiredCycle(withoutOptional(kind), target)) "cycle" else "unresolved"
      } else if (rule == "optionalMissingFails" and hasOptMissing) {
        "unresolved"
      } else if (overBudget) {
        "budget"
      } else if (isTooDeep(stack) and rule != "noDepthLimit") {
        "depth"
      } else {
        "none"
      }
    val isResolved = nextErr == "none" and layers != []
    all {
      phase == "edit" or (phase == "layers" and layers.length() >= WALKED_LAYERS),
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      stepsUsed' = if (overBudget) budgetLimit else rc.steps,
      phase' = if (nextErr == "none") "resolved" else "error",
      errKind' = nextErr,
      resolvedKeys' =
        if (nextErr == "none") Map("a" -> shown("a", ra.value), "b" -> shown("b", rb.value), "c" -> shown("c", rc.value))
        else emptyResolved,
      layers' = layers,
      reference' = reference,
      xs' = if (isResolved) stack.elements else [],
      ys' = if (not(isResolved)) [] else if (stack.isRead) stack.through else stack.elements.append(Y_ELEMENT),
    }
  }

  // Partial resolve of the document with one more field, `name = ${start.x}`. The field `m` closes
  // a way through every key that refers to `m`; nothing refers to `r`. Not covered here: documents
  // with a required cycle or with the fields `x` and `y`, and ways that end in "cycle". The mutant
  // values of `rule` belong to `runResolve`. `brokenEnd` is the end that a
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
      layers == [],
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      phase' = if (grows) "error" else "partial",
      errKind' = if (grows) "badPath" else "none",
      resolvedKeys' = resolvedKeys,
      stepsUsed' = stepsUsed,
      layers' = layers,
      xs' = xs,
      ys' = ys,
      reference' = Map("name" -> name, "start" -> start, "kind" -> k, "outcome" -> outcome),
    }
  }

  action runPartial(name: str, start: str, k: str): bool = partialWith(name, start, k, "")
  // Mutant 7: joins the path without a value and `x` into a new reference (#3178).
  action runPartialRewriting(name: str, start: str, k: str): bool = partialWith(name, start, k, "undefined")
  // Mutant 8: does the same on a way that comes back, until the path is too long (#3178).
  action runPartialGrowing(name: str, start: str, k: str): bool = partialWith(name, start, k, "loop")

  action idle: bool = all {
    not(phase.in(Set("edit", "layers"))),
    rule' = rule,
    kind' = kind,
    target' = target,
    fbKind' = fbKind,
    budgetLimit' = budgetLimit,
    phase' = phase,
    errKind' = errKind,
    resolvedKeys' = resolvedKeys,
    stepsUsed' = stepsUsed,
    layers' = layers,
    reference' = reference,
    xs' = xs,
    ys' = ys,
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
    nondet limit = oneOf(Set(1, 2, 5))
    setBudget(limit),
    nondet layer = oneOf(Set("base", "append", "through"))
    addLayer(layer),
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

  // Walks over fields with a lower layer that refer to themselves, or to each other.
  action stepSelfReferences = any {
    nondet k = oneOf(KEYS)
    setFallbackLit(k),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(Set(k, "a"))
    setReq(k, t),
    nondet k = oneOf(KEYS)
    nondet t = oneOf(Set(k, "a"))
    setOpt(k, t),
    runResolve,
    idle,
  }

  // `a = ${b}` between two optional definitions of `a.x`. The object `b` contains
  // `y = ${a.x}` and may supply `x` itself. Only the highest definition of `x` wins.
  action runObject: bool = {
    val below = if (fbKind.get("a") == "lit") "lower" else "missing"
    val fromObject = if (kind.get("b") == "lit") "middle" else below
    val winner = if (kind.get("a") == "lit") "upper" else fromObject
    val child = if (rule == "childLooksBack") below else winner
    all {
      phase == "edit",
      kind.get("a") == "lit" or (fbKind.get("a") == "lit" and kind.get("b") == "lit"),
      phase' = "object",
      resolvedKeys' = Map("a.x" -> winner, "a.y" -> child, "b.y" -> child),
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      reference' = reference,
      layers' = layers,
      xs' = xs,
      ys' = ys,
    }
  }

  action stepObjects = any {
    setFallbackLit("a"),
    setLit("a"),
    setLit("b"),
    runObject,
    idle,
  }

  // Where a reference stands, with `<r>` for the reference. The lower layer of the field is there
  // when `fbKind` of `a` is "lit", and an upper one when `kind` of `a` is "lit".
  // - "list": `a = ${b}, b = [<r>]`
  // - "nested": `a = ${b}, b = [[<r>]]`
  // - "own": `a = ${?a} [<r>]`
  // - "aroundList": `a.x = ${b}, b = [<r>]`
  // - "aroundObject": `a.x = ${b}, b = {y = <r>}`
  pure val CONTAINERS: Set[str] = Set("list", "nested", "own", "aroundList", "aroundObject")

  // What `${start}` reads inside of `container`. The field `a` is being evaluated, so only a reference that looks
  // back finds a value for it. Without one, it closes a cycle, which is a missing value for an optional reference.
  pure def readInside(container: str, start: str, opt: bool, hasLower: bool, r: str): str = {
    val looksBack = if (container == "own") r != "ownListReadsFinal" else r == "listLooksBack"
    if (looksBack and hasLower) "lower"
    else if (start == "a.k") "upper"
    else if (opt) "missing"
    else "cycle"
  }

  // An upper layer of `a.k` leaves the reference in `b` alone, but one of `a` would hide the reference.
  action runList(container: str, start: str, k: str): bool = all {
    phase == "edit",
    layers == [],
    if (start == "a.k") kind.get("a") == "lit" and container.in(Set("list", "nested")) else kind.get("a") == "absent",
    phase' = "list",
    reference' = Map(
      "name" -> container, "start" -> start, "kind" -> k,
      "outcome" -> readInside(container, start, k == "opt", fbKind.get("a") == "lit", rule)
    ),
    resolvedKeys' = resolvedKeys,
    rule' = rule,
    kind' = kind,
    target' = target,
    fbKind' = fbKind,
    budgetLimit' = budgetLimit,
    errKind' = errKind,
    stepsUsed' = stepsUsed,
    layers' = layers,
    xs' = xs,
    ys' = ys,
  }

  action runAnyList = {
    nondet container = oneOf(CONTAINERS)
    nondet start = oneOf(Set("a", "a.k"))
    nondet refKind = oneOf(Set("req", "opt"))
    runList(container, start, refKind)
  }

  action stepLists = any {
    setFallbackLit("a"),
    setLit("a"),
    runAnyList,
    idle,
  }

  // Which reference goes through a child of the referenced object `{k = ${a.j}}`, with `<r>` for `${` or `${?`. The
  // object is in the layer `a = ${b}`. `a.j.z` is in a lower layer when `fbKind` of `a` is "lit", in an upper one when
  // `kind` of `a` is "lit", and in the object itself when `kind` of `b` is "lit".
  // - "direct": `0 = <r>a.k.z}`
  // - "behind": `0 = <r>c.z}, c = ${a.k}`
  // - "hops": `0 = <r>a.k.z}, b = ${d}`, where the object is `d`
  // - "itself": `a = <r>b.k.z}, b.k = ${?a.j}`, where the path belongs to the evaluation of `a`
  pure val READERS: Set[str] = Set("direct", "behind", "hops", "itself")

  pure def highestOf(hasLower: bool, inObject: bool, hasUpper: bool): str =
    if (hasUpper) "upper" else if (inObject) "middle" else if (hasLower) "lower" else "missing"

  pure def readPath(reader: str, opt: bool, hasLower: bool, inObject: bool, hasUpper: bool, r: str): str =
    if (reader != "itself")
      if (r == "pathLooksBack" and hasLower) "lower" else highestOf(hasLower, inObject, hasUpper)
    else if (hasLower and r != "pathForgetsField") "lower"
    else if (opt) "missing"
    else "unresolved"

  action runPath(reader: str, k: str): bool = {
    val hasLower = fbKind.get("a") == "lit"
    val inObject = kind.get("b") == "lit"
    val hasUpper = kind.get("a") == "lit"
    val final = highestOf(hasLower, inObject, hasUpper)
    all {
      phase == "edit",
      layers == [],
      if (reader == "itself") not(inObject) and not(hasUpper) else final != "missing",
      phase' = "path",
      reference' = Map(
        "name" -> reader, "start" -> if (reader == "itself") "a" else "0", "kind" -> k,
        "outcome" -> readPath(reader, k == "opt", hasLower, inObject, hasUpper, rule)
      ),
      resolvedKeys' =
        if (reader == "itself") resolvedKeys else Map("a.j.z" -> final, "a.k.z" -> final, "b.k.z" -> final),
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      layers' = layers,
      xs' = xs,
      ys' = ys,
    }
  }

  action runAnyPath = {
    nondet reader = oneOf(READERS)
    nondet refKind = oneOf(Set("req", "opt"))
    runPath(reader, refKind)
  }

  action stepPaths = any {
    setFallbackLit("a"),
    setLit("a"),
    setLit("b"),
    runAnyPath,
    idle,
  }

  // A path reads what the same path has in the resolved document, and that is the highest definition.
  val pathReadsFinal: bool = (phase == "path" and reference.get("name") != "itself") implies and {
    reference.get("outcome") == resolvedKeys.get("a.k.z"),
    resolvedKeys.get("a.k.z") == resolvedKeys.get("a.j.z"),
    kind.get("a") == "lit" implies reference.get("outcome") == "upper",
    (kind.get("a") != "lit" and kind.get("b") == "lit") implies reference.get("outcome") == "middle",
  }

  // The path of a field that comes back to the field reads the layers below it.
  val pathKeepsLookBack: bool = (phase == "path" and reference.get("name") == "itself") implies
    (reference.get("outcome") == "lower") == (fbKind.get("a") == "lit")

  // How the object `{l = <r>a.l} [2]}`, with `<r>` for `${` or `${?`, becomes the value of `a`. `a.l = [1]` is in a lower
  // layer when `fbKind` of `a` is "lit".
  // - "direct": `a = ${b}`, where the object is `b`
  // - "hops": `a = ${b}, b = ${c}`, where the object is `c`
  // - "object": `a = ${b} {m = 1}`
  // - "own": the object is a layer of `a` itself, below `a = ${a} {m = 1}`
  pure val SHAPES: Set[str] = Set("direct", "hops", "object", "own")

  // The entry has the lower elements and then its own. No field `a` led to it when it is read first, as `b.l`.
  pure def entryElements(readsBelow: bool, r: str): List[int] = {
    val below = if (readsBelow and r != "entryLosesBelow") [1] else []
    if (r == "entryAppendsTwice") below.concat([2, 2]) else below.append(2)
  }

  action runEntry(shape: str, start: str, k: str): bool = {
    val readsBelow = fbKind.get("a") == "lit" and start != "b.l"
    val needsObject = shape == "object" and start == "b.l" and rule != "entryDropsRequired"
    val isCycle = needsObject or (not(readsBelow) and k == "req")
    val elements = if (isCycle) [] else entryElements(readsBelow, rule)
    all {
      phase == "edit",
      layers == [],
      shape == "own" implies start != "b.l",
      phase' = "entry",
      reference' = Map(
        "name" -> shape, "start" -> start, "kind" -> k, "outcome" -> if (isCycle) "cycle" else "value"
      ),
      xs' = elements,
      ys' = if (shape == "own") [] else elements,
      resolvedKeys' = resolvedKeys,
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      layers' = layers,
    }
  }

  action runAnyEntry = {
    nondet shape = oneOf(SHAPES)
    nondet entryStart = oneOf(Set("", "a.l", "b.l"))
    nondet refKind = oneOf(Set("req", "opt"))
    runEntry(shape, entryStart, refKind)
  }

  action stepEntries = any {
    setFallbackLit("a"),
    runAnyEntry,
    idle,
  }

  // An entry of a referenced object has its own element once, in every field that it is the value of.
  val entryAddsItsElementOnce: bool = (phase == "entry" and reference.get("outcome") == "value") implies and {
    xs.indices().filter(i => xs[i] == 2) == Set(xs.length() - 1),
    reference.get("name") != "own" implies ys == xs,
  }

  // When the entry of b is read first, the required operand of the concatenation leads back to b.
  val entryKeepsBelow: bool = phase == "entry" implies {
    val hasBelow = fbKind.get("a") == "lit" and reference.get("start") != "b.l"
    val requiredOperand = reference.get("start") == "b.l" and reference.get("name") == "object"
    and {
      xs.indices().exists(i => xs[i] == 1) == hasBelow,
      (reference.get("outcome") == "cycle") == (not(hasBelow) and (reference.get("kind") == "req" or requiredOperand)),
      requiredOperand implies (xs == [] and ys == []),
    }
  }

  // How a path comes to the self-reference of `a`, whose lower layer is `a.x.k += 1`, with `<r>` for `${` or `${?`. The
  // other fields have the layers `b.x.z = 3` and `c.x.w = 4` below their reference when `fbKind` of `b` is "lit".
  // - "itself": `0 = <r>a.x}, a = <r>a}`
  // - "twice": `0 = <r>a.x}, a = <r>a}, a.y.k += 2, a = <r>a}`, where both references end the same stack
  // - "direct": `0 = <r>b.x}, a = <r>a}, b = <r>a}`
  // - "hops": `0 = <r>c.x}, a = <r>a}, b = <r>a}, c = <r>b}`
  // - "concat": `0 = <r>b.x}, a = <r>a}, b = {x.z = 3} <r>a}`, where `b` is no merge stack
  // - "behind": `0 = <r>a.x}, a = <r>b}, b = <r>a}`, where `a` refers to itself through `b`
  pure val ROUTES: Set[str] = Set("itself", "twice", "direct", "hops", "concat", "behind")

  action runStacks(route: str, start: str, k: str): bool = {
    val hasOthers = fbKind.get("b") == "lit"
    val others = if (hasOthers and rule != "exhaustionLeaks") "there" else "missing"
    all {
      phase == "edit",
      layers == [],
      fbKind.get("a") == "lit",
      hasOthers implies not(route.in(Set("itself", "twice"))),
      phase' = "stacks",
      reference' = Map("name" -> route, "start" -> start, "kind" -> k, "outcome" -> "value"),
      xs' = if (rule == "exhaustionIgnored") [1, 1] else [1],
      ys' = ys,
      resolvedKeys' = Map("x.z" -> others, "x.w" -> if (route == "hops") others else "missing"),
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      layers' = layers,
    }
  }

  action runAnyStacks = {
    nondet route = oneOf(ROUTES)
    nondet reader = oneOf(Set("0", "zz"))
    nondet refKind = oneOf(Set("req", "opt"))
    runStacks(route, reader, refKind)
  }

  action stepStacks = any {
    setFallbackLit("a"),
    setFallbackLit("b"),
    runAnyStacks,
    idle,
  }

  // A self-reference ends the merge stack of its own field alone. Every other field on the way, and a concatenation,
  // still adds what stands below the reference.
  val otherStacksKeepTheirLayers: bool = phase == "stacks" implies {
    val hasOthers = fbKind.get("b") == "lit"
    and {
      (resolvedKeys.get("x.z") == "there") == hasOthers,
      (resolvedKeys.get("x.w") == "there") == (hasOthers and reference.get("name") == "hops"),
    }
  }

  // The self-reference has read the lower layers of its field, so they are merged once.
  val ownStackIsReadOnce: bool = phase == "stacks" implies xs == [1]

  // `0 = ${a.k}, a.k += 1, a = {k += 2} ${a}` (HOCON.md:398-399,719-736,745-748).
  action runConflictingAppend = {
    val earlier = stackOf(layers, rule)
    val sibling = [earlier.place]
    all {
      phase == "edit",
      layers == ["append"],
      phase' = "conflictingAppend",
      xs' = if (rule == "appendReadsSibling") sibling.concat(earlier.elements) else earlier.elements,
      ys' = sibling,
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      resolvedKeys' = resolvedKeys,
      stepsUsed' = stepsUsed,
      reference' = reference,
      layers' = layers,
    }
  }

  action stepConflictingAppend = any {
    all { layers == [], addLayer("append") },
    runConflictingAppend,
    idle,
  }

  // The self-reference supplies the whole list. The concatenation cannot extend it from below.
  val completedAppendIsIsolated: bool = phase == "conflictingAppend" implies xs == [1]

  // How the append `<append>` of 1, `{x.k += 1}` or `{x.y.k += 1}` when `fbKind` of `b` is "lit", comes to `a.x`:
  // - "chain": `a = ${c}, a = {m = 1}, c = <append> ${?a}`
  // - "hops": `a = ${b}, a = {m = 1}, b = ${c}, c = <append> ${?a}`
  // - "loop": `a = {x = {}}, a = ${c}, c = <append>, c = ${a}`
  // - "inner": `a = <append>, a = ${a}, a = {x = ${a.v}}`, where the append stands at `a.v`
  // - "above": `a = ${c}, c = <append>, a = ${a}, a = {x.k += 2}`, where `a.x` has an append of its own above the copy
  // The field `start` with `${a.x}` or `${?a.x}` reads the copy before all other keys ("0") or after them ("zz").
  pure val COPIES: Set[str] = Set("chain", "hops", "loop", "inner", "above")

  action runCopies(route: str, start: str, k: str): bool = {
    // Only the lookup of a field that has something below it already can read a layer twice.
    val isCycle = rule == "layersReadTwice" and route.in(Set("inner", "above"))
    val copied = if (rule == "copyReadsFinal") [1, 1] else [1]
    all {
      phase == "edit",
      layers == [],
      // `a.x` is `[2]` in "above" without a reader, and with one the jar has `[1, 2]`. The text does not decide it, so the
      // contract names no reader there.
      route == "above" implies start == "",
      phase' = "copies",
      reference' = Map(
        "name" -> route, "start" -> start, "kind" -> k, "outcome" -> if (isCycle) "cycle" else "value"
      ),
      xs' = if (isCycle) [] else if (route == "above") [2] else copied,
      ys' = if (isCycle) [] else [1],
      resolvedKeys' = resolvedKeys,
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      layers' = layers,
    }
  }

  action runAnyCopies = {
    nondet route = oneOf(COPIES)
    nondet reader = oneOf(Set("", "0", "zz"))
    nondet refKind = oneOf(Set("req", "opt"))
    runCopies(route, reader, refKind)
  }

  action stepCopies = any {
    setFallbackLit("b"),
    runAnyCopies,
    idle,
  }

  // An append is evaluated in the field that it is written in. So the copy has what that field has, for every reader,
  // and no element is in either of them twice.
  val copiedAppendAddsItsElementOnce: bool = (phase == "copies" and reference.get("outcome") == "value") implies and {
    ys == [1],
    reference.get("name") != "above" implies xs == ys,
    xs.indices().forall(i => xs.indices().forall(j => xs[i] == xs[j] implies i == j)),
  }

  // The reference of an append is optional and reads lower layers only, so a copy of it closes no cycle.
  val copiedAppendClosesNoCycle: bool = phase == "copies" implies reference.get("outcome") == "value"

  // `omitted` is a top-level definition. `nestedOmitted` reads p.c after p resolved, `pending` reads
  // n.k before n resolved, and `self` reads p.c while p.c itself is being evaluated. In `ownAppend`, an append is the only
  // definition of p.c, and `p = ${p}` stands above it, so a lookup finds a copy of the append.
  pure val TREES: Set[str] = Set("absent", "value", "null", "omitted", "nullParent", "nestedOmitted", "pending", "self", "quoted",
    "ownAppend")
  // The documents in which a nested field without a value is evaluated before the reference `R` reads it. `p` is resolved
  // before `r`, and `n` after it.
  // - "sibling": `p.c = ${?unset}, p.d = ${?p.c}, r = R`
  // - "siblingLayer": `r = ${?unset}, r = R` instead, after the same `p`
  // - "siblingList": `r = ${?unset}, r = [R]` instead, and the element is what the reference reads
  // - "siblingThrough": `r = ${?m}, r = ${?unset}, m = R` instead
  // - "layerSibling": `p.c = ${?unset}, p.d = ${?unset}, p.d = ${?p.c}, r = R`
  // - "copied": `p = ${q}, q.c = ${?unset}, r = R`
  // - "replaced": `n = 9, n.k = ${?unset}, r = R`
  // - "early": `n.k = ${?unset}, a = ${?n}, r = R`, where `a` needs the whole of `n`
  // - "pendingLayer": `n.k = ${?unset}, r = ${?unset}, r = R`
  pure val OMISSIONS: Set[str] = Set("sibling", "siblingLayer", "siblingList", "siblingThrough", "layerSibling", "copied",
    "replaced", "early", "pendingLayer")
  // "requiredSelf": `g = 9, g.c = ${g.c}, r = R`. The required cycle at g.c fails before r reads the path.
  pure val PROBES: Set[str] = OMISSIONS.union(Set("requiredSelf"))
  // The variables that are set: none, the name itself, the name and one below it, or the elements 0 and 1, 0 and 2, or
  // 1 alone of a list.
  pure val VARIABLES: Set[str] = Set("none", "name", "nested", "list", "gap", "noFirst")
  // `${n}`, `${?n}`, `${n[]}`, and `${?n[]}`.
  pure val FORMS: Set[str] = Set("req", "opt", "reqList", "optList")

  // What the environment holds for a reference, or "" when it holds nothing. `[]` is for a single key only.
  pure def variableValue(vars: str, isList: bool, isPath: bool): str =
    if (isList) {
      if (isPath) "" else if (vars == "list") "elements01" else if (vars == "gap") "element0" else ""
    } else if (vars == "name") "variable" else if (vars == "nested") "object" else ""

  // Whether the object around the field is resolved when `R` is read, so that it no longer has the field.
  pure def isResolvedAround(tree: str): bool =
    tree.in(Set("nestedOmitted", "sibling", "siblingLayer", "siblingList", "siblingThrough", "layerSibling", "copied", "early"))

  // Whether an earlier reader outside every merge layer found the field without a value in an unresolved object.
  pure def isSettledAsHidden(tree: str): bool =
    tree.in(Set("sibling", "siblingLayer", "siblingList", "siblingThrough"))

  // Whether `R` is an operand of a merge layer, or a layer leads to it. An element of a list in the layer is neither.
  pure def standsApart(tree: str, r: str): bool =
    tree.in(Set("siblingLayer", "siblingThrough", "pendingLayer")) or (r == "layerListApart" and tree == "siblingList")

  // Whether a nested field without a value lets `R` read the variable.
  pure def exposesVariable(tree: str, r: str): bool =
    if (r == "omissionHidesEnv") false
    else if (r == "omissionSticks") tree.in(Set("nestedOmitted", "early"))
    else if (tree == "replaced") r != "replacedObjectHides"
    else if (isSettledAsHidden(tree) and not(standsApart(tree, r)) and r != "firstReaderForgotten") false
    else isResolvedAround(tree)

  pure def readReference(tree: str, vars: str, form: str, r: str): str = {
    val isOmission = tree == "nestedOmitted" or tree.in(OMISSIONS)
    val path = isOmission or tree.in(Set("nullParent", "pending", "self", "ownAppend"))
    val found = if (tree == "quoted") "" else variableValue(vars, form.in(Set("reqList", "optList")), path)
    val bound = tree.in(Set("value", "null", "omitted", "pending", "self", "ownAppend"))
    val isHidden = if (isOmission) not(exposesVariable(tree, r)) else bound and not(r == "envShadowsTree" and found != "")
    if (tree == "requiredSelf") {
      if (r == "envMasksCycle" and vars == "name") "variable" else "cycle"
    } else if (isHidden and tree.in(Set("value", "null", "ownAppend"))) tree
    else if (not(isHidden) and found != "") found
    else if (form.in(Set("opt", "optList"))) "missing"
    else "unresolved"
  }

  // Each step resolves a fresh document with one reader and the selected tree.
  action runEnvironment(tree: str, vars: str, form: str): bool = all {
    phase.in(Set("edit", "environment")),
    layers == [],
    phase' = "environment",
    reference' = Map("name" -> tree, "start" -> vars, "kind" -> form, "outcome" -> readReference(tree, vars, form, rule)),
    resolvedKeys' = resolvedKeys,
    rule' = rule,
    kind' = kind,
    target' = target,
    fbKind' = fbKind,
    budgetLimit' = budgetLimit,
    errKind' = errKind,
    stepsUsed' = stepsUsed,
    layers' = layers,
    xs' = xs,
    ys' = ys,
  }

  action stepEnvironment = {
    nondet container = oneOf(TREES)
    nondet start = oneOf(VARIABLES)
    nondet refKind = oneOf(FORMS)
    runEnvironment(container, start, refKind)
  }

  action stepOmissions = {
    nondet container = oneOf(PROBES)
    nondet start = oneOf(VARIABLES)
    nondet refKind = oneOf(FORMS)
    runEnvironment(container, start, refKind)
  }

  action runAnyEnvironment = {
    nondet container = oneOf(TREES.union(PROBES))
    nondet start = oneOf(VARIABLES)
    nondet refKind = oneOf(FORMS)
    runEnvironment(container, start, refKind)
  }

  // A lookup bound to a definition keeps its value or omission even after its parent resolves.
  val treeHidesEnv: bool = phase == "environment" implies and {
    reference.get("name") == "requiredSelf" implies reference.get("outcome") == "cycle",
    reference.get("name").in(Set("value", "null", "ownAppend")) implies reference.get("outcome") == reference.get("name"),
    // A nested field hides its variable in an object that is not resolved, and for all who obey its first reader.
    reference.get("name").in(Set("omitted", "pending", "self", "pendingLayer", "sibling", "siblingList")) implies
      reference.get("outcome").in(Set("missing", "unresolved")),
  }

  // The trees in which nothing hides the variable of the path `p.c` or `n.k`.
  pure val EXPOSING: Set[str] =
    Set("nullParent", "nestedOmitted", "siblingLayer", "siblingThrough", "layerSibling", "copied", "replaced", "early")

  // A literal dot in a key cannot name a variable. An index suffix cannot expand a path.
  val envNameEligible: bool = phase == "environment" implies and {
    (reference.get("name") == "quoted" or
      (reference.get("name").in(EXPOSING) and reference.get("kind").in(Set("reqList", "optList"))))
      implies reference.get("outcome").in(Set("missing", "unresolved")),
  }

  // Without a definition in the tree that hides it, `${n}` is the variable `n`, or the object of the variables below `n`.
  val envFillsMissing: bool =
    (phase == "environment" and (reference.get("name") == "absent" or reference.get("name").in(EXPOSING))) implies and {
      (reference.get("outcome") == "variable")
        == (reference.get("start") == "name" and reference.get("kind").in(Set("req", "opt"))),
      (reference.get("outcome") == "object")
        == (reference.get("start") == "nested" and reference.get("kind").in(Set("req", "opt"))),
    }

  // `${n[]}` has the elements before the first gap, so it needs the element 0. Without one it is a missing value.
  val envListEndsAtGap: bool = (phase == "environment" and reference.get("name") == "absent") implies and {
    reference.get("outcome") == "elements01" implies reference.get("start") == "list",
    reference.get("outcome") == "element0" implies reference.get("start") == "gap",
    (reference.get("kind") == "optList" and reference.get("start") == "noFirst")
      implies reference.get("outcome") == "missing",
    (reference.get("kind") == "reqList" and reference.get("start") == "noFirst")
      implies reference.get("outcome") == "unresolved",
  }

  // The documents in which a lookup finds a whole value. `b` has a literal below it when `fbKind` of `b` is "lit":
  // - "identity": `a = ${b}, b = {x = ${?a.x} [2]}, b = ${b}`, after `a = {x = [1]}` with the literal. `xs` and `ys` have
  //   the elements of `a.x` and `b.x`.
  // - "outer": `b.x = {x = 1}, a.x = ${b.x}, b = ${c}, c = ${a}, c.x += 2, a = ${b.x}`, and `b.x = [1]` with the literal.
  //   `xs` and `ys` have the elements of `a` and `c.x`.
  // - "partial": `c.x = {x = ${late}}, c.x = ${late}, c.x = ${c}`, and `c.x = {x = {x = ${late}}}` with the literal. The
  //   first resolve leaves `${late}` written, and the second one has `late = {z = 3}` as its fallback. `xs` has the `z` of
  //   `c.x` and of each object inside it, the outermost first.
  // The field `start` reads the value before all other keys ("0") or after them ("zz"). `kind` is that of its reference,
  // of `${b}` in "identity", and of `${b.x}` in `a.x` in "outer".
  pure val WHOLE_VALUES: Set[str] = Set("identity", "outer", "partial")

  // Elements, or why the resolve fails.
  type Whole = { outcome: str, xs: List[int], ys: List[int] }

  pure def wholeValue(name: str, hasLiteral: bool, r: str): Whole =
    if (name == "identity") {
      val below = if (hasLiteral) [1] else []
      // `${b}` has the append below it, and the append of 2 is evaluated in that one place.
      val value = if (r == "identityAppendsTwice") below.concat([2, 2]) else below.concat([2])
      { outcome: "value", xs: value, ys: value }
    } else if (name == "outer") {
      // `c.x` is the list of its append alone: `${a}` has nothing for `c.x` but what `b.x` gives `a.x`, and `b.x` reads
      // `c.x` through `${c}`. The lower `b.x` belongs to `b`, and `b` has the whole value from `c`.
      if (r != "outerStackLeaks") { outcome: "value", xs: [2], ys: [2] }
      else if (hasLiteral) { outcome: "value", xs: [1, 2], ys: [1, 2] }
      else { outcome: "wrongType", xs: [], ys: [] }
    } else {
      // Each `${c}` adds the lower `c.x` as the entry `x` of the upper one.
      if (r == "copyClosesCycle") { outcome: "cycle", xs: [], ys: [] }
      else { outcome: "value", xs: if (hasLiteral) [3, 3, 3, 3] else [3, 3, 3], ys: [] }
    }

  action runWholeValue(name: str, start: str, k: str): bool = {
    val whole = wholeValue(name, fbKind.get("b") == "lit", rule)
    all {
      phase == "edit",
      layers == [],
      // With a reader of `a.x`, the jar loses the `[1]` that `a` has below. The text does not decide it, so the contract
      // names no reader there.
      (name == "identity" and fbKind.get("b") == "lit") implies start == "",
      phase' = "whole",
      reference' = Map("name" -> name, "start" -> start, "kind" -> k, "outcome" -> whole.outcome),
      xs' = whole.xs,
      ys' = whole.ys,
      resolvedKeys' = resolvedKeys,
      rule' = rule,
      kind' = kind,
      target' = target,
      fbKind' = fbKind,
      budgetLimit' = budgetLimit,
      errKind' = errKind,
      stepsUsed' = stepsUsed,
      layers' = layers,
    }
  }

  action runAnyWholeValue = {
    nondet name = oneOf(WHOLE_VALUES)
    nondet reader = oneOf(Set("", "0", "zz"))
    nondet refKind = oneOf(Set("req", "opt"))
    runWholeValue(name, reader, refKind)
  }

  action stepWholeValues = any {
    setFallbackLit("b"),
    runAnyWholeValue,
    idle,
  }

  def isWhole(name: str): bool = phase == "whole" and reference.get("name") == name

  // The overriding `b = ${b}` changes nothing. So `b.x` has the element of its append once, after what is below it.
  val identityLayerChangesNothing: bool = isWhole("identity") implies and {
    xs == ys,
    xs.select(e => e == 2) == [2],
    xs.select(e => e == 1).length() == (if (fbKind.get("b") == "lit") 1 else 0),
  }

  // The lower `b.x` is no part of what `c.x` has, whatever it is.
  val stackReadToItsEndAddsNothing: bool = isWhole("outer") implies and {
    reference.get("outcome") == "value",
    xs == ys,
    xs.indices().forall(i => xs[i] != 1),
  }

  // No reference leads from the field to the entry with its path, so a partial resolve and one with `late` end.
  val cycleHasAReference: bool = isWhole("partial") implies reference.get("outcome") == "value"

  // What stands in a referenced list or object reads the final value of a field, also when that closes a cycle.
  val elementsReadFinal: bool = (phase == "list" and reference.get("name") != "own") implies and {
    reference.get("outcome") != "lower",
    reference.get("start") == "a.k" implies reference.get("outcome") == "upper",
    (reference.get("start") == "a" and reference.get("kind") == "req") implies reference.get("outcome") == "cycle",
  }

  // An append is an optional reference to its field and a list, and both read the layers below it.
  val ownListLooksBack: bool = (phase == "list" and reference.get("name") == "own") implies
    (reference.get("outcome") == "lower") == (fbKind.get("a") == "lit")

  val childReadsFinal: bool = phase == "object" implies and {
    resolvedKeys.get("a.y") == resolvedKeys.get("a.x"),
    resolvedKeys.get("b.y") == resolvedKeys.get("a.x"),
    resolvedKeys.get("a.x") == (if (kind.get("a") == "lit") "upper" else "middle"),
  }

  val noPartialSuccess: bool =
    (phase == "resolved" implies (errKind == "none" and KEYS.forall(k =>
      resolvedKeys.get(k) == "top" or resolvedKeys.get(k) == "fb" or resolvedKeys.get(k) == "absent"
    )))
      and (phase == "error" implies (errKind != "none" and KEYS.forall(k => resolvedKeys.get(k) == "absent")))

  // A cycle fails only when every reference on it is required and none of them finds a layer to look back at. The
  // first failure in the order of the keys is the one that is reported, and `a` is the first key.
  val cycleIffGraphCycle: bool = and {
    phase == "resolved" implies not(hasUnbreakableCycle(kind, target, fbKind)),
    errKind == "cycle" implies hasUnbreakableCycle(kind, target, fbKind),
    (phase == "error" and inReqCycle("a", kind, target) and fbKind.get("a") != "lit") implies errKind == "cycle",
  }

  // A self-reference reads the layers strictly below its own, so it never reads itself nor what overrides it. A field
  // that refers to itself has the value below it or none, and only a field with nothing below it fails. In `x`, what
  // stands before the element of a layer comes from the layers strictly below that layer, down to the last "base".
  // After `runEntry`, `xs` holds the elements of `a.l`, whose layers are not in `layers`. `entryKeepsBelow` covers them.
  // After `runStacks`, it holds those of a path, which `ownStackIsReadOnce` covers, and after `runCopies` those of a
  // copy, which `copiedAppendAddsItsElementOnce` covers. After `runWholeValue`, `identityLayerChangesNothing` and
  // `stackReadToItsEndAddsNothing` cover them.
  val selfRefReadsBelow: bool = and {
    KEYS.forall(k => (kind.get(k).in(Set("req", "opt")) and target.get(k) == k) implies and {
      (phase == "resolved" and fbKind.get(k) == "lit") implies resolvedKeys.get(k) == "fb",
      (phase == "resolved" and fbKind.get(k) != "lit")
        implies (kind.get(k) == "opt" and resolvedKeys.get(k) == "absent"),
    }),
    errKind == "cycle" implies KEYS.exists(k => inReqCycle(k, kind, target) and fbKind.get(k) != "lit"),
    not(phase.in(Set("entry", "stacks", "copies", "whole"))) implies xs.indices().forall(p => xs[p] != Y_ELEMENT implies {
      def isHidden(i) = layers.indices().exists(j => j > i and layers[j] == "base")
      val readable = layers.indices().filter(i => i + 1 < xs[p] and not(isHidden(i))).map(i => i + 1)
      xs.indices().filter(q => q < p and xs[q] != Y_ELEMENT).map(q => xs[q]) == readable
    }),
  }

  val optionalMissingRemoves: bool = and {
    errKind == "unresolved" implies KEYS.exists(k => kind.get(k) == "req"),
    phase == "resolved" implies KEYS.forall(k =>
      (kind.get(k) == "opt" and target.get(k).in(Set(k, "m")) and fbKind.get(k) == "absent")
        implies resolvedKeys.get(k) == "absent"
    ),
  }

  val mergeStackOrder: bool =
    phase == "resolved" implies KEYS.forall(k => and {
      kind.get(k) == "lit" implies resolvedKeys.get(k) == "top",
      (kind.get(k) == "absent" and fbKind.get(k) == "lit") implies resolvedKeys.get(k) == "fb",
      (kind.get(k) == "opt" and target.get(k).in(Set(k, "m")) and fbKind.get(k) == "lit")
        implies resolvedKeys.get(k) == "fb",
    })

  // Two fields that refer to each other: the first one reads its own lower layer through the second.
  val lookBackCrossesFields: bool =
    (phase == "resolved" and kind.get("a").in(Set("req", "opt")) and target.get("a") == "b"
      and fbKind.get("a") == "lit" and kind.get("b").in(Set("req", "opt")) and target.get("b") == "a")
      implies (resolvedKeys.get("a") == "fb" and resolvedKeys.get("b") == "top")

  // `x` has the element of each layer that no later "base" hides, and the element of `y` once when one of
  // those layers reads through it. The top layer comes last.
  val appendKeepsBelow: bool =
    (phase == "resolved" and layers != []) implies and {
      layers.indices().forall(i => {
        val isHidden = layers.indices().exists(j => j > i and layers[j] == "base")
        and {
          xs.indices().exists(p => xs[p] == i + 1) == not(isHidden),
          (layers[i] == "through" and not(isHidden)) implies xs.indices().exists(p => xs[p] == Y_ELEMENT),
        }
      }),
      xs.indices().forall(p => (p > 0 and xs[p - 1] != Y_ELEMENT) implies xs[p - 1] < xs[p]),
      xs[xs.length() - 1] == layers.length(),
    }

  // `y` has what stood below the reference to it, and its own element last.
  val readThroughLooksBack: bool =
    (phase == "resolved" and layers != []) implies and {
      ys[ys.length() - 1] == Y_ELEMENT,
      ys.length() <= xs.length() + 1,
      ys.indices().forall(p => p < ys.length() - 1 implies xs[p] == ys[p]),
    }

  // Only a stack of `DEPTH_LIMIT` layers whose references cross the stack of `y` too is refused.
  val depthBound: bool = and {
    errKind == "depth" implies (layers.length() == MAX_LAYERS and readsThrough(layers)),
    phase == "resolved" implies not(
      layers.length() == MAX_LAYERS and readsThrough(layers)
        and layers.indices().forall(i => i > 0 implies layers[i] != "base")
    ),
  }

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
      and partialKeepsReference and childReadsFinal and elementsReadFinal and ownListLooksBack
      and pathReadsFinal and pathKeepsLookBack and entryAddsItsElementOnce and entryKeepsBelow
      and otherStacksKeepTheirLayers and ownStackIsReadOnce and completedAppendIsIsolated
      and copiedAppendAddsItsElementOnce and copiedAppendClosesNoCycle
      and identityLayerChangesNothing and stackReadToItsEndAddsNothing and cycleHasAReference
      and selfRefReadsBelow and lookBackCrossesFields and appendKeepsBelow and readThroughLooksBack and depthBound
      and treeHidesEnv and envFillsMissing and envListEndsAtGap and envNameEligible

  run referencedObjectReadsLaterChildTest =
    init.then(setLit("a")).then(runObject)
      .expect(childReadsFinal and resolvedKeys.get("b.y") == "upper")

  run referencedObjectSuppliesChildTest =
    init.then(setFallbackLit("a")).then(setLit("b")).then(runObject)
      .expect(childReadsFinal and resolvedKeys.get("a.y") == "middle")

  run bugChildLooksBackTest =
    initChildLooksBack.then(setFallbackLit("a")).then(setLit("b")).then(runObject)
      .expect(not(childReadsFinal) and resolvedKeys.get("a.y") == "lower")

  // `a = [1], a = ${b}, b = [${a}]`
  run referencedListClosesCycleTest =
    init.then(setFallbackLit("a")).then(runList("list", "a", "req"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  // `a = [1], a = ${b}, b = [[${?a}]]`
  run referencedListLeavesOutOptionalTest =
    init.then(setFallbackLit("a")).then(runList("nested", "a", "opt"))
      .expect(reference.get("outcome") == "missing" and invariant)

  // `a = {k = 1}, a = ${b}, b = [${a.k}], a = {k = 2}`
  run referencedListReadsLaterChildTest =
    init.then(setFallbackLit("a")).then(setLit("a")).then(runList("list", "a.k", "req"))
      .expect(reference.get("outcome") == "upper" and invariant)

  // `a.x = 1, a.x = ${b}, b = {y = ${a}}`
  run objectAroundTheFieldClosesCycleTest =
    init.then(setFallbackLit("a")).then(runList("aroundObject", "a", "req"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  // `a = [1], a = ${?a} [${a}]`
  run ownListLooksBackTest =
    init.then(setFallbackLit("a")).then(runList("own", "a", "req"))
      .expect(reference.get("outcome") == "lower" and invariant)

  run bugListLooksBackTest =
    initListLooksBack.then(setFallbackLit("a")).then(runList("list", "a", "req"))
      .expect(not(elementsReadFinal) and reference.get("outcome") == "lower")

  run bugOwnListReadsFinalTest =
    initOwnListReadsFinal.then(setFallbackLit("a")).then(runList("own", "a", "req"))
      .expect(not(ownListLooksBack) and reference.get("outcome") == "cycle")

  // `0 = ${a.k.z}, a.j.z = lower, a = ${b}, b = {j = {z = middle}, k = ${a.j}}`
  run pathReadsTheObjectTest =
    init.then(setFallbackLit("a")).then(setLit("b")).then(runPath("direct", "req"))
      .expect(reference.get("outcome") == "middle" and invariant)

  // `0 = ${?c.z}, c = ${a.k}, a.j.z = lower, a = ${b}, a.j.z = upper, b = {k = ${a.j}}`
  run pathBehindAReferenceReadsTheHighestLayerTest =
    init.then(setFallbackLit("a")).then(setLit("a")).then(runPath("behind", "opt"))
      .expect(reference.get("outcome") == "upper" and invariant)

  // `a.j.z = lower, a = ${b.k.z}, b.k = ${?a.j}`
  run pathOfTheFieldItselfLooksBackTest =
    init.then(setFallbackLit("a")).then(runPath("itself", "req"))
      .expect(reference.get("outcome") == "lower" and invariant)

  // `a = ${b.k.z}, b.k = ${?a.j}`
  run pathOfTheFieldItselfWithNothingBelowTest =
    init.then(runPath("itself", "req"))
      .expect(reference.get("outcome") == "unresolved" and invariant)

  run bugPathLooksBackTest =
    initPathLooksBack.then(setFallbackLit("a")).then(setLit("b")).then(runPath("direct", "req"))
      .expect(not(pathReadsFinal) and reference.get("outcome") == "lower")

  run bugPathForgetsFieldTest =
    initPathForgetsField.then(setFallbackLit("a")).then(runPath("itself", "opt"))
      .expect(not(pathKeepsLookBack) and reference.get("outcome") == "missing")

  // `a.l = [1], a = ${b}, b = {l = ${a.l} [2]}`
  run entryOfAReferencedObjectLooksBackOnceTest =
    init.then(setFallbackLit("a")).then(runEntry("direct", "", "req"))
      .expect(xs == [1, 2] and ys == [1, 2] and invariant)

  // `0 = ${a.l}, a.l = [1], a = ${b}, b = ${c}, c = {l = ${?a.l} [2]}`
  run entryBehindTwoReferencesLooksBackOnceTest =
    init.then(setFallbackLit("a")).then(runEntry("hops", "a.l", "opt"))
      .expect(xs == [1, 2] and ys == [1, 2] and invariant)

  // `a = {l = ${?a.l} [2]}, a = ${a} {m = 1}`
  run entryOfTheFieldItselfWithNothingBelowTest =
    init.then(runEntry("own", "a.l", "opt"))
      .expect(xs == [2] and invariant)

  // `a = ${b} {m = 1}, b = {l = ${a.l} [2]}`
  run entryWithNothingBelowClosesACycleTest =
    init.then(runEntry("object", "", "req"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  // `0 = ${b.l}, a.l = [1], a = ${b}, b = {l = ${a.l} [2]}`
  run entryReadFirstClosesACycleTest =
    init.then(setFallbackLit("a")).then(runEntry("direct", "b.l", "req"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  // The required `${b}` in `a = ${b} {m = 1}` reaches the entry that is being read first.
  run requiredOperandClosesACycleTest =
    init.then(runEntry("object", "b.l", "opt"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  run requiredOperandClosesACycleWithLowerEntryTest =
    init.then(setFallbackLit("a")).then(runEntry("object", "b.l", "opt"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  run optionalEntryReadThroughTheConcatenationTest =
    init.then(runEntry("object", "a.l", "opt"))
      .expect(xs == [2] and ys == [2] and invariant)

  run bugEntryDropsRequiredTest =
    initEntryDropsRequired.then(runEntry("object", "b.l", "opt"))
      .expect(not(entryKeepsBelow) and xs == [2] and ys == [2])

  run bugEntryDropsRequiredWithLowerEntryTest =
    initEntryDropsRequired.then(setFallbackLit("a")).then(runEntry("object", "b.l", "opt"))
      .expect(not(entryKeepsBelow) and xs == [2] and ys == [2])

  run bugEntryAppendsTwiceTest =
    initEntryAppendsTwice.then(setFallbackLit("a")).then(runEntry("direct", "", "req"))
      .expect(not(entryAddsItsElementOnce) and xs == [1, 2, 2])

  run bugEntryLosesBelowTest =
    initEntryLosesBelow.then(setFallbackLit("a")).then(runEntry("direct", "", "req"))
      .expect(not(entryKeepsBelow) and xs == [2])

  // `0 = ${b.x}, a.x.k += 1, a = ${a}, b.x.z = 3, b = ${a}`
  run selfReferenceLeavesAnotherStackItsLayersTest =
    init.then(setFallbackLit("a")).then(setFallbackLit("b")).then(runStacks("direct", "0", "req"))
      .expect(xs == [1] and resolvedKeys == Map("x.z" -> "there", "x.w" -> "missing") and invariant)

  // `zz = ${?c.x}, a.x.k += 1, a = ${?a}, b.x.z = 3, b = ${?a}, c.x.w = 4, c = ${?b}`
  run selfReferenceLeavesEveryStackOnTheWayItsLayersTest =
    init.then(setFallbackLit("a")).then(setFallbackLit("b")).then(runStacks("hops", "zz", "opt"))
      .expect(xs == [1] and resolvedKeys == Map("x.z" -> "there", "x.w" -> "there") and invariant)

  // `0 = ${b.x}, a.x.k += 1, a = ${a}, b = {x.z = 3} ${a}`
  run selfReferenceLeavesAConcatenationItsObjectsTest =
    init.then(setFallbackLit("a")).then(setFallbackLit("b")).then(runStacks("concat", "0", "req"))
      .expect(resolvedKeys.get("x.z") == "there" and invariant)

  // `0 = ${a.x}, a.x.k += 1, a = ${b}, b.x.z = 3, b = ${a}`
  run selfReferenceBehindAnotherFieldLeavesItsLayersTest =
    init.then(setFallbackLit("a")).then(setFallbackLit("b")).then(runStacks("behind", "0", "req"))
      .expect(xs == [1] and resolvedKeys.get("x.z") == "there" and invariant)

  // `0 = ${a.x}, a.x.k += 1, a = ${a}`
  run selfReferenceEndsItsOwnStackTest =
    init.then(setFallbackLit("a")).then(runStacks("itself", "0", "req"))
      .expect(xs == [1] and resolvedKeys.get("x.z") == "missing" and invariant)

  // `0 = ${a.x}, a.x.k += 1, a = ${a}, a.y.k += 2, a = ${a}`
  run twoSelfReferencesEndTheirStackTest =
    init.then(setFallbackLit("a")).then(runStacks("twice", "0", "req"))
      .expect(xs == [1] and resolvedKeys.get("x.z") == "missing" and invariant)

  run bugExhaustionLeaksTest =
    initExhaustionLeaks.then(setFallbackLit("a")).then(setFallbackLit("b")).then(runStacks("direct", "0", "req"))
      .expect(not(otherStacksKeepTheirLayers) and ownStackIsReadOnce and resolvedKeys.get("x.z") == "missing")

  run bugExhaustionIgnoredTest =
    initExhaustionIgnored.then(setFallbackLit("a")).then(runStacks("itself", "0", "req"))
      .expect(not(ownStackIsReadOnce) and otherStacksKeepTheirLayers and xs == [1, 1])

  run completedAppendIsIsolatedTest =
    init.then(addLayer("append")).then(runConflictingAppend)
      .expect(xs == [1] and ys == [2] and invariant)

  run bugAppendReadsSiblingTest =
    initAppendReadsSibling.then(addLayer("append")).then(runConflictingAppend)
      .expect(not(completedAppendIsIsolated) and xs == [2, 1])

  // `0 = ${a.x}, a = ${c}, a = {m = 1}, c = {x.k += 1} ${?a}`
  run copiedAppendAddsItsElementOnceTest =
    init.then(runCopies("chain", "0", "req"))
      .expect(xs == [1] and ys == [1] and invariant)

  // `zz = ${?a.x}, a = ${b}, a = {m = 1}, b = ${c}, c = {x.y.k += 1} ${?a}`
  run copiedAppendBehindTwoReferencesAddsItsElementOnceTest =
    init.then(setFallbackLit("b")).then(runCopies("hops", "zz", "opt"))
      .expect(xs == [1] and ys == [1] and invariant)

  // `0 = ${a.x}, a = {x = {}}, a = ${c}, c = {x.k += 1}, c = ${a}`
  run copiedAppendOfFieldsThatReferToEachOtherTest =
    init.then(runCopies("loop", "0", "req"))
      .expect(xs == [1] and ys == [1] and invariant)

  // `a = {v.k += 1}, a = ${a}, a = {x = ${a.v}}`
  run copiedAppendInsideItsOwnObjectTest =
    init.then(runCopies("inner", "", "req"))
      .expect(xs == [1] and ys == [1] and invariant)

  // `a = ${c}, c = {x.k += 1}, a = ${a}, a = {x.k += 2}`
  run appendAboveACopiedOneClosesNoCycleTest =
    init.then(runCopies("above", "", "req"))
      .expect(xs == [2] and ys == [1] and invariant)

  run bugCopyReadsFinalTest =
    initCopyReadsFinal.then(runCopies("chain", "0", "req"))
      .expect(not(copiedAppendAddsItsElementOnce) and copiedAppendClosesNoCycle and xs == [1, 1] and ys == [1])

  run bugLayersReadTwiceTest =
    initLayersReadTwice.then(runCopies("above", "", "req"))
      .expect(not(copiedAppendClosesNoCycle) and copiedAppendAddsItsElementOnce)

  run envFillsMissingTest =
    init.then(runEnvironment("absent", "name", "req"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("nullParent", "nested", "opt"))
      .expect(reference.get("outcome") == "object" and invariant)

  run omittedChildTest =
    init.then(runEnvironment("nestedOmitted", "name", "opt"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("nestedOmitted", "nested", "req"))
      .expect(reference.get("outcome") == "object" and invariant)
      .then(runEnvironment("self", "name", "opt"))
      .expect(reference.get("outcome") == "missing" and invariant)
      .then(runEnvironment("pending", "name", "req"))
      .expect(reference.get("outcome") == "unresolved" and invariant)
      .then(runEnvironment("quoted", "name", "opt"))
      .expect(reference.get("outcome") == "missing" and invariant)
      .then(runEnvironment("nestedOmitted", "list", "reqList"))
      .expect(reference.get("outcome") == "unresolved" and invariant)

  run bugOmissionHidesEnvTest =
    initOmissionHidesEnv.then(runEnvironment("nestedOmitted", "name", "opt"))
      .expect(not(envFillsMissing) and reference.get("outcome") == "missing")

  run nestedOmissionTest =
    init.then(runEnvironment("sibling", "name", "opt"))
      .expect(reference.get("outcome") == "missing" and invariant)
      .then(runEnvironment("siblingLayer", "name", "req"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("siblingList", "nested", "req"))
      .expect(reference.get("outcome") == "unresolved" and invariant)
      .then(runEnvironment("siblingThrough", "nested", "opt"))
      .expect(reference.get("outcome") == "object" and invariant)
      .then(runEnvironment("layerSibling", "name", "opt"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("copied", "name", "req"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("replaced", "name", "opt"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("early", "name", "opt"))
      .expect(reference.get("outcome") == "variable" and invariant)
      .then(runEnvironment("pendingLayer", "name", "opt"))
      .expect(reference.get("outcome") == "missing" and invariant)

  run requiredSelfWithVariableTest =
    init.then(runEnvironment("requiredSelf", "name", "req"))
      .expect(reference.get("outcome") == "cycle" and invariant)

  run bugEnvMasksCycleTest =
    initEnvMasksCycle.then(runEnvironment("requiredSelf", "name", "req"))
      .expect(not(treeHidesEnv) and reference.get("outcome") == "variable")

  run bugOmissionSticksTest =
    initOmissionSticks.then(runEnvironment("siblingLayer", "name", "opt"))
      .expect(not(envFillsMissing) and reference.get("outcome") == "missing")

  run bugFirstReaderForgottenTest =
    initFirstReaderForgotten.then(runEnvironment("sibling", "name", "opt"))
      .expect(not(treeHidesEnv) and reference.get("outcome") == "variable")

  run bugReplacedObjectHidesTest =
    initReplacedObjectHides.then(runEnvironment("replaced", "name", "req"))
      .expect(not(envFillsMissing) and reference.get("outcome") == "unresolved")

  run bugLayerListApartTest =
    initLayerListApart.then(runEnvironment("siblingList", "name", "opt"))
      .expect(not(treeHidesEnv) and reference.get("outcome") == "variable")

  run treeHidesEnvTest =
    init.then(runEnvironment("value", "name", "req"))
      .expect(reference.get("outcome") == "value" and invariant)
      .then(runEnvironment("null", "name", "opt"))
      .expect(reference.get("outcome") == "null" and invariant)
      .then(runEnvironment("omitted", "name", "req"))
      .expect(reference.get("outcome") == "unresolved" and invariant)
      .then(runEnvironment("ownAppend", "name", "opt"))
      .expect(reference.get("outcome") == "ownAppend" and invariant)

  run envListEndsAtGapTest =
    init.then(runEnvironment("absent", "list", "optList"))
      .expect(reference.get("outcome") == "elements01" and invariant)
      .then(runEnvironment("absent", "gap", "reqList"))
      .expect(reference.get("outcome") == "element0" and invariant)
      .then(runEnvironment("absent", "noFirst", "reqList"))
      .expect(reference.get("outcome") == "unresolved" and invariant)

  run bugEnvShadowsTreeTest =
    initEnvShadowsTree.then(runEnvironment("null", "name", "req"))
      .expect(not(treeHidesEnv) and reference.get("outcome") == "variable")

  // `0 = ${a.x}, a = ${b}, b = {x = ${?a.x} [2]}, b = ${b}`
  run identityLayerChangesNothingTest =
    init.then(runWholeValue("identity", "0", "req"))
      .expect(xs == [2] and ys == [2] and invariant)

  // `a = {x = [1]}, a = ${b}, b = {x = ${?a.x} [2]}, b = ${?b}`
  run identityLayerKeepsWhatIsBelowTest =
    init.then(setFallbackLit("b")).then(runWholeValue("identity", "", "opt"))
      .expect(xs == [1, 2] and ys == [1, 2] and invariant)

  // `b.x = {x = 1}, a.x = ${b.x}, b = ${c}, c = ${a}, c.x += 2, a = ${b.x}`
  run stackReadToItsEndAddsNothingTest =
    init.then(runWholeValue("outer", "", "req"))
      .expect(xs == [2] and ys == [2] and invariant)

  // `zz = ${?a}, b.x = [1], a.x = ${?b.x}, b = ${c}, c = ${a}, c.x += 2, a = ${b.x}`
  run stackReadToItsEndAddsNoLowerListTest =
    init.then(setFallbackLit("b")).then(runWholeValue("outer", "zz", "opt"))
      .expect(xs == [2] and ys == [2] and invariant)

  // `c.x = {x = ${late}}, c.x = ${late}, c.x = ${c}`, and then with `late = {z = 3}`
  run cycleHasAReferenceTest =
    init.then(runWholeValue("partial", "", "req"))
      .expect(xs == [3, 3, 3] and invariant)

  run bugIdentityAppendsTwiceTest =
    initIdentityAppendsTwice.then(runWholeValue("identity", "", "req"))
      .expect(not(identityLayerChangesNothing) and stackReadToItsEndAddsNothing and xs == [2, 2])

  run bugOuterStackLeaksTest =
    initOuterStackLeaks.then(runWholeValue("outer", "", "req"))
      .expect(not(stackReadToItsEndAddsNothing) and reference.get("outcome") == "wrongType")

  run bugOuterStackLeaksIntoAListTest =
    initOuterStackLeaks.then(setFallbackLit("b")).then(runWholeValue("outer", "", "req"))
      .expect(not(stackReadToItsEndAddsNothing) and xs == [1, 2])

  run bugCopyClosesCycleTest =
    initCopyClosesCycle.then(runWholeValue("partial", "", "req"))
      .expect(not(cycleHasAReference) and identityLayerChangesNothing and stackReadToItsEndAddsNothing)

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

  run requiredSelfReferenceReadsBelowTest =
    init
      .then(setFallbackLit("a"))
      .then(setReq("a", "a"))
      .then(setReq("b", "a"))
      .then(runResolve)
      .expect(resolvedKeys == Map("a" -> "fb", "b" -> "top", "c" -> "absent") and invariant)

  // `a = ${a}` alone, and the same behind an optional reference.
  run requiredSelfReferenceWithNothingBelowTest =
    init
      .then(setOpt("a", "b"))
      .then(setReq("b", "b"))
      .then(setFallbackLit("c"))
      .then(setReq("c", "c"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "cycle" and invariant)

  // Observed on the jar: the cycle breaks at `a`, where it is entered, so only the layer below `a` helps.
  run requiredCycleLooksBackWhereItIsEnteredTest =
    init
      .then(setFallbackLit("b"))
      .then(setReq("a", "b"))
      .then(setReq("b", "a"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "cycle" and invariant)

  // Observed on the jar: `b` keeps what it read below the top layer of `a`.
  run lookBackThroughAnotherFieldTest =
    init
      .then(setFallbackLit("a"))
      .then(setOpt("a", "b"))
      .then(setFallbackLit("b"))
      .then(setOpt("b", "a"))
      .then(runResolve)
      .expect(resolvedKeys == Map("a" -> "fb", "b" -> "top", "c" -> "absent") and invariant)

  // Observed on the jar: `c` is omitted while `a` is evaluated, and has a value once `a` is known.
  run omissionInsideACycleIsNotKeptTest =
    init
      .then(setOpt("a", "b"))
      .then(setFallbackLit("b"))
      .then(setOpt("b", "c"))
      .then(setOpt("c", "a"))
      .then(runResolve)
      .expect(resolvedKeys == Map("a" -> "top", "b" -> "fb", "c" -> "top") and invariant)

  run repeatedAppendTest =
    init
      .then(addLayer("base"))
      .then(addLayer("append"))
      .then(addLayer("append"))
      .then(runResolve)
      .expect(phase == "resolved" and xs == [1, 2, 3] and ys == [1, 2, 3, 9] and invariant)

  run appendReadsThroughAnotherStackTest =
    init
      .then(addLayer("base"))
      .then(addLayer("through"))
      .then(addLayer("append"))
      .then(runResolve)
      .expect(phase == "resolved" and xs == [1, 9, 2, 3] and ys == [1, 9] and invariant)

  run baseHidesTheLayersBelowTest =
    init
      .then(addLayer("through"))
      .then(addLayer("base"))
      .then(addLayer("append"))
      .then(runResolve)
      .expect(phase == "resolved" and xs == [2, 3] and ys == [2, 3, 9] and invariant)

  run depthLimitTest =
    init
      .then(addLayer("base"))
      .then(addLayer("append"))
      .then(addLayer("append"))
      .then(addLayer("through"))
      .then(runResolve)
      .expect(phase == "error" and errKind == "depth" and xs == [] and invariant)

  run bugAppendDropsBelowTest =
    initAppendDropsBelow
      .then(addLayer("base"))
      .then(addLayer("append"))
      .then(addLayer("append"))
      .then(addLayer("append"))
      .then(runResolve)
      .expect(not(appendKeepsBelow) and not(selfRefReadsBelow))

  run bugInnermostLookBackTest =
    initInnermostLookBack
      .then(addLayer("append"))
      .then(addLayer("base"))
      .then(addLayer("through"))
      .then(addLayer("append"))
      .then(runResolve)
      .expect(not(appendKeepsBelow))

  run bugSelfReferenceReadsCurrentValueTest =
    initSelfReferenceReadsCurrentValue
      .then(setFallbackLit("a"))
      .then(setReq("a", "a"))
      .then(runResolve)
      .expect(errKind == "cycle" and not(selfRefReadsBelow))

  run bugNoDepthLimitTest =
    initNoDepthLimit
      .then(addLayer("base"))
      .then(addLayer("append"))
      .then(addLayer("append"))
      .then(addLayer("through"))
      .then(runResolve)
      .expect(not(depthBound))
}

// The proof that `quint verify` runs: `invariant` holds after one step from any document that is
// still being edited. Edits lead from such a document to another one, every other step but `idle`
// ends the run, and `idle` changes nothing, so one step covers runs of every length. `runEnvironment` can
// follow itself, but it overwrites all that it changed, so the first one already leads to the same state.
module config_resolution_induction {
  import config_resolution as model

  pure val KINDS: Set[str] = Set("absent", "lit", "req", "opt")
  pure val NO_REFERENCE: str -> str = Map("name" -> "", "start" -> "", "kind" -> "", "outcome" -> "")

  // Only a key that is a substitution has a target.
  pure def targetsFit(ks: str -> str, ts: str -> str): bool =
    model::KEYS.forall(k => (ts.get(k) == "") == ks.get(k).in(Set("absent", "lit")))

  pure val LAYERS: Set[str] = Set("base", "append", "through")

  // One layer at most reads through `y`.
  pure def readsThroughOnce(ls: List[str]): bool =
    ls.indices().forall(i => ls.indices().forall(j => (ls[i] == "through" and ls[j] == "through") implies i == j))

  action anyDocument = {
    nondet ks = model::KEYS.setOfMaps(KINDS).oneOf()
    nondet ts = model::KEYS.setOfMaps(model::TARGETS.union(Set(""))).oneOf()
    nondet fbs = model::KEYS.setOfMaps(Set("absent", "lit")).oneOf()
    nondet limit = Set(1, 2, 5).oneOf()
    nondet lowest = LAYERS.oneOf()
    nondet second = LAYERS.oneOf()
    nondet third = LAYERS.oneOf()
    nondet highest = LAYERS.oneOf()
    nondet count = 0.to(model::MAX_LAYERS).oneOf()
    val ls = [lowest, second, third, highest].slice(0, count)
    all {
      targetsFit(ks, ts),
      readsThroughOnce(ls),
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
      model::layers' = ls,
      model::xs' = [],
      model::ys' = [],
    }
  }

  action init = any { model::init, anyDocument }
  action step = any {
    model::step, model::runObject, model::runAnyList, model::runAnyPath, model::runAnyEntry,
    model::runAnyStacks, model::runConflictingAppend, model::runAnyCopies, model::runAnyEnvironment,
    model::runAnyWholeValue,
  }

  // Every state that is still being edited is one that `anyDocument` can choose.
  val editsStayDocuments: bool = model::phase == "edit" implies and {
    model::rule == "hocon",
    model::KEYS.forall(k => and {
      model::kind.get(k).in(KINDS),
      model::target.get(k).in(model::TARGETS.union(Set(""))),
      model::fbKind.get(k).in(Set("absent", "lit")),
    }),
    targetsFit(model::kind, model::target),
    model::budgetLimit.in(Set(1, 2, 5)),
    model::errKind == "none",
    model::resolvedKeys == model::emptyResolved,
    model::stepsUsed == 0,
    model::reference == NO_REFERENCE,
    model::layers.length() <= model::MAX_LAYERS,
    model::layers.indices().forall(i => model::layers[i].in(LAYERS)),
    readsThroughOnce(model::layers),
    model::xs == [],
    model::ys == [],
  }

  val inductive: bool = model::invariant and editsStayDocuments
}
