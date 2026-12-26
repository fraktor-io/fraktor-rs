// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// How the resolver of `fraktor-config-kernel` evaluates self-referential substitutions, and where it
// retains the results (#1015 CFG-12).
//
// Pekko v2.0.0 has no counterpart. It delegates HOCON to the external library `config` v1.4.9.
//
// Behavioral reference: Lightbend `config` v1.4.9 (Apache-2.0, #974 exception):
// - `HOCON.md` "Self-Referential Substitutions": a substitution looks forward to the final value. A
//   cycle is broken by removing the field and all fields that override it from the lookup document.
//   A cycle counts as a missing value for an optional substitution. A substitution has one value.
// - `HOCON.md` "Examples of Self-Referential Substitutions": `a = ${b}` and `b = ${a}` over earlier
//   values of both fields give both fields the same value.
//
// Changed on purpose, to keep the model small:
// - Every object has at most the key `x`, and a list has at most one item.
// - `${b.x}` evaluates the whole field `b`. The resolver evaluates only the layers with that key.
// - An evaluation is a merge stack in a scope. The resolver also tracks the definitions in the stack.
// - A completed field gives its value to the direct targets of its substitutions only.
module config_self_reference_rules {
  type Contract = { restrictedInDocument: bool, unfinishedRetained: bool, readsOwnOrLater: bool }

  pure val unbroken: Contract =
    { restrictedInDocument: false, unfinishedRetained: false, readsOwnOrLater: false }

  // An evaluation of a field begins at the layer `first`, inside substitutions at the layers `open`
  // of the same field. Layer 0 is the latest definition.
  pure def enter(c: Contract, open: Set[int], first: int): Contract =
    { ...c, readsOwnOrLater: c.readsOwnOrLater or open.exists(layer => first <= layer) }

  // A result is retained. `waits` tells that it left out a link to an evaluation that is still active.
  pure def retain(c: Contract, inDocument: bool, restricted: bool, waits: bool): Contract =
    { ...c,
      restrictedInDocument: c.restrictedInDocument or (inDocument and restricted),
      unfinishedRetained: c.unfinishedRetained or waits }

  pure def contractHolds(c: Contract): bool = and {
    not(c.restrictedInDocument),
    not(c.unfinishedRetained),
    not(c.readsOwnOrLater),
  }
}

module config_self_reference {
  import config_self_reference_rules.*

  // One definition of a field. `child` puts the body under the key `x`. `inner` reads `${target.x}`.
  type Layer = { child: bool, body: str, target: str, inner: bool, optional: bool }
  // The first visible layer of each field. 0 is no restriction.
  type Scope = str -> int
  type Frame = { path: str, scope: Scope, layer: int, acc: int, cycleAt: int, mark: int }
  type Retained = { path: str, scope: Scope, value: int, cycleAt: int }
  type Reply = { kind: str, value: int, cycleAt: int }

  pure val FIELDS: Set[str] = Set("a", "b", "c", "m")
  pure val DOCUMENT: Scope = FIELDS.mapBy(_ => 0)
  pure val NO_CYCLE: int = 100
  pure val UNKNOWN: int = -1

  // Values are numbers: 0 is missing, 1 and 5 are the HOCON numbers 1 and 2, 2 is `{}`, 4v is
  // `{x=v}`, 3 is `[]` and 4v+3 is `[v]`.
  pure def isObject(v: int): bool = v == 2 or (v > 0 and v % 4 == 0)
  pure def childOf(v: int): int = if (v > 0 and v % 4 == 0) v / 4 else 0
  pure def objectOf(v: int): int = if (v == 0) 2 else 4 * v
  pure def listOf(v: int): int = 4 * v + 3
  pure def hides(v: int): bool = v != 0 and not(isObject(v))

  // `top` is defined later than `low`. Three levels are enough for the documents of this model.
  pure def mergeFlat(top: int, low: int): int = if (top == 0) low else top
  pure def mergeInner(top: int, low: int): int =
    if (isObject(top) and isObject(low)) objectOf(mergeFlat(childOf(top), childOf(low))) else mergeFlat(top, low)
  pure def merge(top: int, low: int): int =
    if (isObject(top) and isObject(low)) objectOf(mergeInner(childOf(top), childOf(low))) else mergeFlat(top, low)

  pure def constant(body: str): Layer = { child: false, body: body, target: "m", inner: false, optional: false }
  pure def reference(target: str): Layer =
    { child: false, body: "ref", target: target, inner: false, optional: false }
  pure def optionally(target: str): Layer = { ...reference(target), optional: true }
  pure def underX(layer: Layer): Layer = { ...layer, child: true }
  pure def inList(layer: Layer): Layer = { ...layer, body: "list" }

  pure def document3(a: List[Layer], b: List[Layer], c: List[Layer]): str -> List[Layer] =
    Map("a" -> a, "b" -> b, "c" -> c, "m" -> [])

  // The latest definition comes first.
  pure val CATALOG: str -> (str -> List[Layer]) = Map(
    // a=${b}, b=1, b=${a}, b=${c}, c=[${b}]
    "listCycle" -> document3(
      [reference("b")], [reference("c"), reference("a"), constant("one")], [inList(reference("b"))]),
    // a=${b}, b.x=${?c}, b.x=${?c}, b=${?a}, c=${?b}, c={}
    "nestedMerge" -> document3(
      [reference("b")],
      [optionally("a"), underX(optionally("c")), underX(optionally("c"))],
      [constant("empty"), optionally("b")]),
    // a=${b.x}, b.x=1, b=${c}, c={x=[${b}]}
    "childPath" -> document3(
      [{ ...reference("b"), inner: true }],
      [reference("c"), underX(constant("one"))],
      [underX(inList(reference("b")))]),
    "optionalSelf" -> document3([optionally("a")], [constant("one")], []),
    "optionalPair" -> document3([optionally("b")], [optionally("a")], []),
    "optionalInMerge" -> document3([underX(optionally("a")), underX(constant("one"))], [reference("a")], []),
    // a=1, b=2, a=${b}, b=${a}
    "exchange" -> document3([reference("b"), constant("one")], [reference("a"), constant("two")], []),
    "requiredSelf" -> document3([reference("a")], [], []),
    "requiredPair" -> document3([reference("b")], [reference("a")], []),
    "missingTarget" -> document3([optionally("b")], [reference("m")], []),
    "hiddenCycle" -> document3([constant("one"), reference("a")], [reference("a")], [])
  )

  // "scoped" is the contract. Every other rule breaks one decision, for a negative control.
  var rule: str
  var phase: str
  var remaining: Set[str]
  var chosen: str
  var layers: str -> List[Layer]
  var todo: List[str]
  var frames: List[Frame]
  var reply: Reply
  // The memo tables: results for the whole document, for one scope, and for an unfinished cycle.
  var known: str -> int
  var scoped: Set[Retained]
  var waiting: List[Retained]
  var outcome: str
  // Where the last step put a result, or what it decided about a cycle.
  var decided: str
  var seen: Contract

  pure val NO_REPLY: Reply = { kind: "none", value: 0, cycleAt: NO_CYCLE }
  pure def valueReply(v: int, cycleAt: int): Reply = { kind: "value", value: v, cycleAt: cycleAt }
  pure def least(a: int, b: int): int = if (a < b) a else b

  pure def isPlainReference(layer: Layer): bool = layer.body == "ref" and not(layer.child)

  // A definition that is a substitution sees only the definitions of its field below itself.
  pure def scopeOf(stack: List[Layer], path: str, index: int, scope: Scope, r: str): Scope =
    if (isPlainReference(stack[index]) and index + 1 < stack.length())
      scope.set(path, if (r == "seesItself") index else index + 1)
    else scope

  pure def isRestricted(scope: Scope): bool = FIELDS.exists(f => scope.get(f) > 0)

  // Whether the substitutions of `path` lead to a field that shows only its earlier definitions.
  pure def looksBack(doc: str -> List[Layer], path: str, scope: Scope): bool =
    doc.get(path).indices().exists(i => and {
      i >= scope.get(path),
      isPlainReference(doc.get(path)[i]),
      scopeOf(doc.get(path), path, i, scope, "scoped").get(doc.get(path)[i].target) > 0,
    })
  pure def leadsBack(doc: str -> List[Layer], path: str, scope: Scope): bool = or {
    looksBack(doc, path, scope),
    doc.get(path).indices().exists(i => and {
      i >= scope.get(path),
      isPlainReference(doc.get(path)[i]),
      looksBack(doc, doc.get(path)[i].target, scopeOf(doc.get(path), path, i, scope, "scoped")),
    }),
  }

  // The values that the completed field `path` gives to the targets of its substitutions.
  pure def withTargets(
    table: str -> int, results: Set[Retained], doc: str -> List[Layer], path: str, evaluated: int
  ): str -> int =
    // No field of the catalogue has more than three definitions.
    [0, 1, 2].select(i => i < evaluated).foldl(table, (acc, i) => {
      val layer = doc.get(path)[i]
      val scope = scopeOf(doc.get(path), path, i, DOCUMENT, "scoped")
      val given = results.filter(r => r.path == layer.target and r.scope == scope and r.value != 0)
      if (isPlainReference(layer) and not(layer.inner) and layer.target != path and isRestricted(scope)
        and acc.get(layer.target) == UNKNOWN and not(leadsBack(doc, layer.target, scope)) and given != Set())
        acc.set(layer.target, given.fold(0, (_, r) => r.value))
      else acc
    })

  val top: Frame = frames[frames.length() - 1]
  val own: int = frames.length() - 1
  val stack: List[Layer] = layers.get(top.path)
  val current: Layer = stack[top.layer]
  val lookupScope: Scope = scopeOf(stack, top.path, top.layer, top.scope, rule)
  // Later definitions decide the value already, so the other layers are never evaluated.
  val isFinished: bool = top.layer >= stack.length() or hides(top.acc)
  // The key `x` is decided already, so the body of this layer is never evaluated.
  val isHidden: bool = current.child and hides(childOf(top.acc))
  val isConstant: bool = Set("one", "two", "empty").contains(current.body)

  action initWith(r: str): bool = all {
    rule' = r,
    phase' = "choose",
    remaining' = CATALOG.keys(),
    chosen' = "",
    layers' = document3([], [], []),
    todo' = [],
    frames' = [],
    reply' = NO_REPLY,
    known' = DOCUMENT,
    scoped' = Set(),
    waiting' = [],
    outcome' = "",
    decided' = "",
    seen' = unbroken,
  }

  action init: bool = initWith("scoped")
  // Mutant 1: a result under a restriction goes to the table of the whole document.
  action initGlobalCommit: bool = initWith("globalCommit")
  // Mutant 2: a definition still sees itself when it looks back.
  action initSeesItself: bool = initWith("seesItself")
  // Mutant 3: an optional link of a cycle is an error.
  action initOptionalCycleFails: bool = initWith("optionalCycleFails")

  action keepDocument: bool = all {
    rule' = rule, remaining' = remaining, chosen' = chosen, layers' = layers,
  }
  action keepTables: bool = all { known' = known, scoped' = scoped }
  action decideNothing: bool = decided' = ""

  action choose(name: str): bool = {
    val doc = CATALOG.get(name)
    // A field with several definitions goes first, because it can give its targets a value.
    val merged = ["a", "b", "c"].select(f => doc.get(f).length() > 1)
    all {
      phase == "choose",
      rule' = rule,
      phase' = "run",
      remaining' = remaining.exclude(Set(name)),
      chosen' = name,
      layers' = doc,
      todo' = merged.concat(["a", "b", "c"]),
      frames' = [],
      reply' = NO_REPLY,
      known' = FIELDS.mapBy(f => if (doc.get(f).length() == 0) 0 else UNKNOWN),
      scoped' = Set(),
      waiting' = [],
      outcome' = "",
      decided' = "",
      seen' = seen,
    }
  }

  action beginField: bool = all {
    phase == "run",
    frames.length() == 0,
    reply.kind == "none",
    todo.length() > 0,
    keepDocument, keepTables, decideNothing,
    phase' = phase,
    waiting' = waiting,
    reply' = NO_REPLY,
    outcome' = outcome,
    seen' = seen,
    if (known.get(todo[0]) != UNKNOWN) all { todo' = todo.tail(), frames' = frames }
    else all {
      todo' = todo,
      frames' = [{ path: todo[0], scope: DOCUMENT, layer: 0, acc: 0, cycleAt: NO_CYCLE, mark: 0 }],
    },
  }

  action finishDocument: bool = all {
    phase == "run",
    frames.length() == 0,
    reply.kind == "none",
    todo.length() == 0,
    keepDocument, keepTables, decideNothing,
    phase' = "choose",
    todo' = todo,
    frames' = frames,
    reply' = reply,
    waiting' = waiting,
    outcome' = "resolved",
    seen' = seen,
  }

  action failDocument(error: str, decision: str): bool = all {
    keepDocument, keepTables,
    phase' = "choose",
    todo' = [],
    frames' = [],
    reply' = NO_REPLY,
    waiting' = [],
    outcome' = error,
    decided' = decision,
    seen' = seen,
  }

  // Merges the value of the current layer and goes to the layer below.
  action advance(body: int, cycleAt: int, decision: str): bool = {
    val value = if (current.child) objectOf(body) else body
    all {
      keepDocument, keepTables,
      phase' = phase,
      todo' = todo,
      waiting' = waiting,
      reply' = NO_REPLY,
      outcome' = outcome,
      decided' = decision,
      seen' = seen,
      frames' = frames.replaceAt(own, { ...top,
        layer: top.layer + 1, acc: merge(top.acc, value), cycleAt: least(top.cycleAt, cycleAt) }),
    }
  }

  action readLayer: bool = all {
    phase == "run",
    frames.length() > 0,
    reply.kind == "none",
    not(isFinished),
    isHidden or isConstant,
    if (isHidden) advance(childOf(top.acc), NO_CYCLE, "")
    else advance(if (current.body == "one") 1 else if (current.body == "two") 5 else 2, NO_CYCLE, ""),
  }

  // Looks up the target of the current substitution in the tables, or begins to evaluate it.
  action lookUp: bool = {
    val target = current.target
    val results = scoped.filter(r => r.path == target and r.scope == lookupScope)
    val unfinished = waiting.select(r => r.path == target and r.scope == lookupScope)
    val active = frames.indices().filter(i => frames[i].path == target and frames[i].scope == lookupScope)
    val open = frames.indices()
      .filter(i => and {
        frames[i].path == target,
        isPlainReference(layers.get(target)[frames[i].layer]),
        frames[i].layer + 1 < layers.get(target).length(),
      })
      .map(i => frames[i].layer)
    val nextReply =
      if (lookupScope.get(target) == 0 and known.get(target) != UNKNOWN) valueReply(known.get(target), NO_CYCLE)
      else if (results != Set()) valueReply(results.fold(0, (_, r) => r.value), NO_CYCLE)
      else if (unfinished.length() > 0) valueReply(unfinished[0].value, unfinished[0].cycleAt)
      else if (active != Set()) { kind: "cycle", value: 0, cycleAt: active.fold(NO_CYCLE, (x, y) => least(x, y)) }
      else NO_REPLY
    all {
      phase == "run",
      frames.length() > 0,
      reply.kind == "none",
      not(isFinished),
      not(isHidden or isConstant),
      keepDocument, keepTables, decideNothing,
      phase' = phase,
      todo' = todo,
      waiting' = waiting,
      outcome' = outcome,
      reply' = nextReply,
      if (nextReply.kind != "none") all { frames' = frames, seen' = seen }
      else all {
        frames' = frames.append({ path: target, scope: lookupScope, layer: lookupScope.get(target),
          acc: 0, cycleAt: NO_CYCLE, mark: waiting.length() }),
        seen' = enter(seen, open, lookupScope.get(target)),
      },
    }
  }

  action useValue: bool = {
    val value = if (current.inner) childOf(reply.value) else reply.value
    val looksBackHere = lookupScope.get(current.target) > 0 and not(current.inner)
    val holders = frames.indices().filter(i => frames[i].path == current.target)
    all {
      phase == "run",
      frames.length() > 0,
      reply.kind == "value",
      if (value != 0 or current.optional)
        advance(if (current.body == "list") listOf(value) else value, reply.cycleAt, "")
      else if (looksBackHere and holders != Set())
        // Nothing is defined below, so the substitution leads back to the field itself.
        all {
          keepDocument, keepTables, decideNothing,
          phase' = phase, todo' = todo, frames' = frames, waiting' = waiting, outcome' = outcome, seen' = seen,
          reply' = { kind: "cycle", value: 0, cycleAt: holders.fold(0, (x, y) => if (x > y) x else y) },
        }
      else failDocument("unresolved", ""),
    }
  }

  // An optional substitution that is a link of the cycle counts as missing. Any other one passes the
  // cycle on to the substitution around it.
  action unwindCycle: bool = all {
    phase == "run",
    frames.length() > 0,
    reply.kind == "cycle",
    if (current.optional and reply.cycleAt <= own and rule != "optionalCycleFails")
      advance(if (current.body == "list") listOf(0) else 0, reply.cycleAt, "Omit")
    else if (own == 0) failDocument("cycle", "Fail")
    else all {
      keepDocument, keepTables,
      decided' = "Fail",
      phase' = phase, todo' = todo, outcome' = outcome, seen' = seen, reply' = reply,
      frames' = frames.slice(0, own),
      waiting' = waiting.slice(0, top.mark),
    },
  }

  action completeField: bool = {
    val result = { path: top.path, scope: top.scope, value: top.acc, cycleAt: top.cycleAt }
    val waits = top.cycleAt < own
    val settled = if (waits) [] else waiting.slice(top.mark, waiting.length()).append(result)
    val global = settled.select(r => not(isRestricted(r.scope)) or rule == "globalCommit")
    val local = settled.select(r => isRestricted(r.scope)).foldl(scoped, (acc, r) => acc.union(Set(r)))
    val table = global.foldl(known, (acc, r) =>
      if (acc.get(r.path) == UNKNOWN) acc.set(r.path, r.value) else acc)
    all {
      phase == "run",
      frames.length() > 0,
      reply.kind == "none",
      isFinished,
      keepDocument,
      phase' = phase,
      todo' = todo,
      outcome' = outcome,
      frames' = frames.slice(0, own),
      reply' = if (own == 0) NO_REPLY else valueReply(top.acc, if (waits) top.cycleAt else NO_CYCLE),
      decided' =
        if (waits) { if (top.acc != 0) "Pending" else "Discard" }
        else if (isRestricted(top.scope) and rule != "globalCommit") "Restricted"
        else "Document",
      waiting' =
        if (not(waits)) waiting.slice(0, top.mark)
        else if (top.acc != 0) waiting.append(result)
        else waiting,
      scoped' = local,
      known' =
        if (own == 0 and stack.length() > 1) withTargets(table, local, layers, top.path, top.layer) else table,
      seen' = settled.foldl(seen, (acc, r) =>
        retain(acc, global.indices().exists(i => global[i] == r), isRestricted(r.scope), waits)),
    }
  }

  action stay: bool = all {
    keepDocument, keepTables, decideNothing,
    phase' = phase, todo' = todo, frames' = frames, reply' = reply, waiting' = waiting,
    outcome' = outcome, seen' = seen,
  }

  action stop: bool = all { phase == "choose", remaining == Set(), stay }

  action step = any {
    all {
      remaining != Set(),
      nondet name = oneOf(remaining)
      choose(name),
    },
    beginField,
    finishDocument,
    readLayer,
    lookUp,
    useValue,
    unwindCycle,
    completeField,
    stop,
  }

  // A lookup of a field inside one of its substitutions starts below that substitution.
  val selfRefReadsBelow: bool = frames.indices().forall(i => {
    val defs = layers.get(frames[i].path)
    val at = frames[i].layer
    and { at + 1 < defs.length(), i < own, isPlainReference(defs[at]) } implies
      frames.indices().forall(j =>
        (j > i and frames[j].path == frames[i].path) implies frames[j].scope.get(frames[j].path) > at)
  })

  // The same field in the same scope is never active twice, so every evaluation ends.
  val noRepeatedEvaluation: bool = frames.indices().forall(i => frames.indices().forall(j =>
    (frames[i].path == frames[j].path and frames[i].scope == frames[j].scope) implies i == j))

  // Scopes only narrow on the way inward.
  val scopesNarrow: bool = frames.indices().forall(i =>
    i > 0 implies FIELDS.forall(f => frames[i - 1].scope.get(f) <= frames[i].scope.get(f)))

  // `a = ${b}` as the only definition gives `a` the value of `b`.
  val aliasesAgree: bool = outcome == "resolved" implies FIELDS.forall(f => {
    val defs = layers.get(f)
    and { defs.length() == 1, isPlainReference(defs[0]), not(defs[0].inner) } implies
      known.get(f) == known.get(defs[0].target)
  })

  val contractKept = contractHolds(seen)

  val invariant = and {
    contractKept, selfRefReadsBelow, noRepeatedEvaluation, scopesNarrow, aliasesAgree,
  }

  action resolveStep: bool = any {
    beginField, finishDocument, readLayer, lookUp, useValue, unwindCycle, completeField,
    all { phase == "choose", outcome != "", stay },
  }

  pure def values(a: int, b: int, c: int): str -> int = Map("a" -> a, "b" -> b, "c" -> c, "m" -> 0)

  action checkedStep: bool = all { invariant, resolveStep }
  def ended(end: str, table: str -> int): bool =
    invariant and outcome == end and (end == "resolved" implies known == table)

  // Counterexample 1: all three fields are `[1]`.
  run listCycleTest =
    init.then(choose("listCycle")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(7, 7, 7)))
  // Counterexample 2: `a` and `b` are both `{x={}}`.
  run nestedMergeTest =
    init.then(choose("nestedMerge")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(8, 8, 2)))
  // Counterexample 3: `a` is `[{x=1}]`.
  run childPathTest =
    init.then(choose("childPath")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(19, 76, 76)))
  // Counterexample 4: optional cycles count as missing.
  run optionalSelfTest =
    init.then(choose("optionalSelf")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(0, 1, 0)))
  run optionalPairTest =
    init.then(choose("optionalPair")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(0, 0, 0)))
  run optionalInMergeTest =
    init.then(choose("optionalInMerge")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(4, 4, 0)))
  run exchangeTest =
    init.then(choose("exchange")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(1, 1, 0)))
  run requiredSelfTest =
    init.then(choose("requiredSelf")).then(40.reps(_ => checkedStep)).expect(ended("cycle", values(0, 0, 0)))
  run requiredPairTest =
    init.then(choose("requiredPair")).then(40.reps(_ => checkedStep)).expect(ended("cycle", values(0, 0, 0)))
  run missingTargetTest =
    init.then(choose("missingTarget")).then(40.reps(_ => checkedStep)).expect(ended("unresolved", values(0, 0, 0)))
  run hiddenCycleTest =
    init.then(choose("hiddenCycle")).then(40.reps(_ => checkedStep)).expect(ended("resolved", values(1, 1, 0)))

  // A restricted result in the document table breaks the contract on counterexample 2.
  run globalCommitBreaksNestedMergeTest =
    initGlobalCommit.then(choose("nestedMerge")).then(40.reps(_ => resolveStep))
      .expect(chosen == "nestedMerge" and seen.restrictedInDocument)
  // On counterexample 1 it also changes the values: `a` is 1, but `c` is `[1]`.
  run globalCommitChangesListCycleTest =
    initGlobalCommit.then(choose("listCycle")).then(40.reps(_ => resolveStep))
      .expect(outcome == "resolved" and known == values(1, 1, 7))
  run seesItselfFailsExchangeTest =
    initSeesItself.then(choose("exchange")).then(40.reps(_ => resolveStep)).expect(outcome == "cycle")
}
