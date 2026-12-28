// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Version vectors as their owner sees them: a write raises the version of its node, a merge keeps the
// highest version of every node, a comparison tells which history contains the other, and pruning moves the
// history of a removed node to another node.
//
// A vector names the nodes that have a version. The versions that the counter hands out start at 1, but a caller
// may build a vector with any number.
//
// `quint verify` proves the invariant by induction: one call on any two vectors that have it leads to vectors that
// have it. So no number of calls limits the proof, and no version does. Runs and replays walk from `start`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:31-47, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:86-91, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:192-261, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:279-331, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:342-403
// spec: distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:43-273
// Differences: none.
module version_vector_contract {
  // fraktor-added: three nodes, by their place in the order of `UniqueAddress`.
  pure val NODES = Set(1, 2, 3)

  // fraktor-added: the same nodes in the order in which a comparison walks over them.
  pure val NODES_IN_ORDER = [1, 2, 3]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:90
  pure val FIRST_VERSION = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:88
  pure val ZERO = 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:38-47
  pure val CREATED: Set[Versions] = Set(Map(1 -> 0), Map(3 -> 0), Map(1 -> -1, 2 -> 0), Map(1 -> 0, 3 -> -1))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:31-32
  pure val EMPTY: Versions = Map()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:342
  type Versions = int -> int

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:56-59
  type Order = After | Before | Same | Concurrent

  // fraktor-added: names one of the two vectors of the model.
  type Side = Left | Right

  // fraktor-added: what the last call answered. A change keeps the vector that it started from.
  type Answer =
    | Created
    | Changed({ was: Versions, changed: bool })
    | Compared(Order)

  // fraktor-added: two vectors, the next version of the counter, and the last answer.
  type State = { left: Versions, right: Versions, counter: int, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Create({ side: Side, versions: Versions })
    | Increment({ side: Side, node: int })
    | Adopt({ side: Side })
    | Merge({ side: Side })
    | Compare({ side: Side })
    | Prune({ side: Side, removed: int, into: int })
    | Cleanup({ side: Side, removed: int })
    | MutantZeroIsKept({ side: Side })
    | MutantLowerVersionWins({ side: Side })
    | MutantMissingNodeIsSame({ side: Side })
    | MutantPruneKeepsNode({ side: Side, removed: int, into: int })
    | MutantPruneForgetsWrite({ side: Side, removed: int, into: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:90
  pure val initial: State = { left: EMPTY, right: EMPTY, counter: FIRST_VERSION, answer: Created }

  // fraktor-added: the other vector of the model.
  pure def opposite(side: Side): Side = if (side == Left) Right else Left

  // fraktor-added: the vector that a side names.
  pure def vectorAt(s: State, side: Side): Versions = if (side == Left) s.left else s.right

  // fraktor-added: the state after one vector changed.
  pure def withVector(s: State, side: Side, now: Versions, counter: int): State = {
    val answer = Changed({ was: vectorAt(s, side), changed: vectorAt(s, side) != now })
    if (side == Left) { left: now, right: s.right, counter: counter, answer: answer }
    else { left: s.left, right: now, counter: counter, answer: answer }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:279-403
  pure def known(versions: Versions, node: int): bool = versions.keys().contains(node)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:357-360
  pure def versionOr0(versions: Versions, node: int): int = if (known(versions, node)) versions.get(node) else ZERO

  // fraktor-added: the vector without a node.
  pure def without(versions: Versions, node: int): Versions =
    versions.keys().exclude(Set(node)).mapBy(other => versions.get(other))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:378-380
  pure def added(versions: Versions, others: Versions): Versions = {
    val higher = others.keys().filter(node => others.get(node) > versionOr0(versions, node))
    versions.keys().union(higher).mapBy(node => if (higher.contains(node)) others.get(node) else versions.get(node))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:307-390
  pure def merged(mine: Versions, theirs: Versions): Versions =
    if (theirs.keys() == Set()) { if (mine.keys().size() == 1) added(theirs, mine) else mine }
    else if (mine.keys() == Set()) theirs
    else if (theirs.keys().size() > 1) added(theirs, mine)
    else if (mine.keys().size() > 1) added(mine, theirs)
    else mine.keys().union(theirs.keys()).mapBy(node =>
      if (known(mine, node) and (not(known(theirs, node)) or mine.get(node) >= theirs.get(node))) mine.get(node)
      else theirs.get(node))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:203-233
  pure def isBelow(mine: Versions, theirs: Versions, node: int): bool =
    known(theirs, node) and (not(known(mine, node)) or mine.get(node) < theirs.get(node))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:203-233
  pure def comparedNext(order: Order, below: bool, above: bool): Order =
    if (below) { if (order == After or order == Concurrent) Concurrent else Before }
    else if (above) { if (order == Before or order == Concurrent) Concurrent else After }
    else order

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:192-242
  pure def compared(mine: Versions, theirs: Versions): Order =
    NODES_IN_ORDER.foldl(Same, (order, node) =>
      comparedNext(order, isBelow(mine, theirs, node), isBelow(theirs, mine, node)))

  // fraktor-added: the vector that called, and the other one.
  pure def calledOn(s: State, side: Side): { mine: Versions, theirs: Versions } =
    { mine: vectorAt(s, side), theirs: vectorAt(s, opposite(side)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:252-257
  pure def answersTheDefinition(mine: Versions, theirs: Versions, order: Order): bool = {
    val within = NODES.forall(node => not(isBelow(theirs, mine, node)))
    val covers = NODES.forall(node => not(isBelow(mine, theirs, node)))
    match order {
      | Same => within and covers
      | Before => within and not(covers)
      | After => covers and not(within)
      | Concurrent => not(within) and not(covers)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:252-257
  pure def comparisonHolds(s: State, side: Side): bool = {
    val pair = calledOn(s, side)
    match s.answer {
      | Compared(order) => answersTheDefinition(pair.mine, pair.theirs, order)
      | _ => false
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:307-390
  pure def keeps(now: Versions, versions: Versions, others: Versions, drops: bool): bool = NODES.forall(node =>
    known(versions, node) implies
      if (drops and versions.get(node) <= ZERO and not(known(others, node))) not(known(now, node))
      else known(now, node) and now.get(node) >= versions.get(node))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:263-266
  pure def mergeHolds(s: State, side: Side): bool = {
    val pair = calledOn(s, side)
    match s.answer {
      | Changed(change) => and {
          change.changed iff change.was != pair.mine,
          NODES.forall(node => known(pair.mine, node) implies or {
            known(change.was, node) and pair.mine.get(node) == change.was.get(node),
            known(pair.theirs, node) and pair.mine.get(node) == pair.theirs.get(node),
          }),
          keeps(pair.mine, change.was, pair.theirs,
            pair.theirs.keys().size() > 1 or (pair.theirs.keys() == Set() and change.was.keys().size() == 1)),
          keeps(pair.mine, pair.theirs, change.was,
            pair.theirs.keys().size() == 1 and change.was.keys().size() > 1),
        }
      | _ => false
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:55-65
  pure def writeHolds(s: State, side: Side, written: int, removed: Set[int]): bool = {
    val now = vectorAt(s, side)
    match s.answer {
      | Changed(change) => and {
          change.changed,
          known(now, written) and (known(change.was, written) implies now.get(written) > change.was.get(written)),
          NODES.forall(node => node != written implies and {
            known(now, node) iff (known(change.was, node) and not(removed.contains(node))),
            known(now, node) implies now.get(node) == change.was.get(node),
          }),
        }
      | _ => false
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:401-403
  pure def cleanupHolds(s: State, side: Side, removed: int): bool = {
    val now = vectorAt(s, side)
    match s.answer {
      | Changed(change) => and {
          change.changed iff known(change.was, removed),
          now == without(change.was, removed),
        }
      | _ => false
    }
  }

  // fraktor-added: what every call needs from the vectors, and leaves behind.
  pure def isBelowTheCounter(s: State): bool = and {
    s.counter >= FIRST_VERSION,
    Set(s.left, s.right).forall(versions =>
      versions.keys().forall(node => NODES.contains(node) and versions.get(node) < s.counter)),
  }

  // fraktor-added: starts with two empty vectors.
  action start: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: any two vectors below any counter, reachable or not. No call reads the last answer or the last
  // action, and every call replaces both.
  action anywhere: bool = {
    nondet counter = Int.oneOf()
    all {
      counter >= FIRST_VERSION,
      {
        nondet leftNodes = NODES.powerset().oneOf()
        nondet leftOne = Int.oneOf()
        nondet leftTwo = Int.oneOf()
        nondet leftThree = Int.oneOf()
        nondet rightNodes = NODES.powerset().oneOf()
        nondet rightOne = Int.oneOf()
        nondet rightTwo = Int.oneOf()
        nondet rightThree = Int.oneOf()
        val s = {
          left: leftNodes.mapBy(node => if (node == 1) leftOne else if (node == 2) leftTwo else leftThree),
          right: rightNodes.mapBy(node => if (node == 1) rightOne else if (node == 2) rightTwo else rightThree),
          counter: counter,
          answer: Created,
        }
        all { isBelowTheCounter(s), state' = s, lastAction' = Init }
      },
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:38-47
  action create(side: Side, versions: Versions): bool = all {
    state' = withVector(state, side, versions, state.counter),
    lastAction' = Create({ side: side, versions: versions }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:351-354
  action increment(side: Side, node: int): bool = all {
    state' = withVector(state, side, vectorAt(state, side).put(node, state.counter), state.counter + 1),
    lastAction' = Increment({ side: side, node: node }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:155
  action adopt(side: Side): bool = all {
    state' = withVector(state, side, vectorAt(state, opposite(side)), state.counter),
    lastAction' = Adopt({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:307-389
  action merge(side: Side): bool = all {
    state' = withVector(state, side, merged(vectorAt(state, side), vectorAt(state, opposite(side))), state.counter),
    lastAction' = Merge({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:259-261
  action compare(side: Side): bool = all {
    state' = { ...state, answer: Compared(compared(vectorAt(state, side), vectorAt(state, opposite(side)))) },
    lastAction' = Compare({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:398-399
  action prune(side: Side, removed: int, into: int): bool = all {
    state' = withVector(state, side,
      without(vectorAt(state, side), removed).put(into, state.counter), state.counter + 1),
    lastAction' = Prune({ side: side, removed: removed, into: into }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:401-403
  action cleanup(side: Side, removed: int): bool = all {
    state' = withVector(state, side, without(vectorAt(state, side), removed), state.counter),
    lastAction' = Cleanup({ side: side, removed: removed }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet side = Set(Left, Right).oneOf()
    nondet node = NODES.oneOf()
    nondet into = NODES.oneOf()
    nondet versions = CREATED.oneOf()
    any {
      create(side, versions),
      increment(side, node),
      adopt(side),
      merge(side),
      compare(side),
      prune(side, node, into),
      cleanup(side, node),
    }
  }

  // fraktor-added: negative control, a merge that keeps every version of 0 which only one vector has.
  action mutantZeroIsKept(side: Side): bool = {
    val mine = vectorAt(state, side)
    val theirs = vectorAt(state, opposite(side))
    val everyone = mine.keys().union(theirs.keys()).mapBy(node => if (known(mine, node)) mine.get(node) else theirs.get(node))
    all {
      merged(mine, theirs) != everyone,
      state' = withVector(state, side, everyone, state.counter),
      lastAction' = MutantZeroIsKept({ side: side }),
    }
  }

  // fraktor-added: negative control, a merge that keeps the lower of two versions of one node.
  action mutantLowerVersionWins(side: Side): bool = {
    val mine = vectorAt(state, side)
    val theirs = vectorAt(state, opposite(side))
    all {
      NODES.exists(node => known(theirs, node) and isBelow(theirs, mine, node)),
      state' = withVector(state, side, mine.keys().union(theirs.keys()).mapBy(node =>
        if (known(mine, node) and not(known(theirs, node) and isBelow(theirs, mine, node))) mine.get(node)
        else theirs.get(node)), state.counter),
      lastAction' = MutantLowerVersionWins({ side: side }),
    }
  }

  // fraktor-added: negative control, a comparison that skips a node which only one vector names.
  action mutantMissingNodeIsSame(side: Side): bool = {
    val mine = vectorAt(state, side)
    val theirs = vectorAt(state, opposite(side))
    all {
      mine != theirs,
      mine.keys().intersect(theirs.keys()).forall(node => mine.get(node) == theirs.get(node)),
      state' = { ...state, answer: Compared(Same) },
      lastAction' = MutantMissingNodeIsSame({ side: side }),
    }
  }

  // fraktor-added: negative control, a pruned vector that still names the removed node.
  action mutantPruneKeepsNode(side: Side, removed: int, into: int): bool = all {
    known(vectorAt(state, side), removed) and removed != into,
    state' = withVector(state, side, vectorAt(state, side).put(into, state.counter), state.counter + 1),
    lastAction' = MutantPruneKeepsNode({ side: side, removed: removed, into: into }),
  }

  // fraktor-added: negative control, a pruned vector without a new version of the node that takes over.
  action mutantPruneForgetsWrite(side: Side, removed: int, into: int): bool = all {
    known(vectorAt(state, side), removed),
    state' = withVector(state, side, without(vectorAt(state, side), removed), state.counter),
    lastAction' = MutantPruneForgetsWrite({ side: side, removed: removed, into: into }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:86-91
  val versionsAreBelowTheCounter: bool = isBelowTheCounter(state)

  // fraktor-added: what the last call promises.
  val answerHolds: bool = match lastAction {
    | Init => state.answer == Created
    | Create(call) => vectorAt(state, call.side) == call.versions
    | Increment(call) => writeHolds(state, call.side, call.node, Set())
    | Adopt(call) => state.left == state.right
    | Merge(call) => mergeHolds(state, call.side)
    | Compare(call) => comparisonHolds(state, call.side)
    | Prune(call) => writeHolds(state, call.side, call.into, Set(call.removed))
    | Cleanup(call) => cleanupHolds(state, call.side, call.removed)
    | MutantZeroIsKept(call) => mergeHolds(state, call.side)
    | MutantLowerVersionWins(call) => mergeHolds(state, call.side)
    | MutantMissingNodeIsSame(call) => comparisonHolds(state, call.side)
    | MutantPruneKeepsNode(call) => writeHolds(state, call.side, call.into, Set(call.removed))
    | MutantPruneForgetsWrite(call) => writeHolds(state, call.side, call.into, Set(call.removed))
  }

  // fraktor-added: everything that a caller can rely on.
  val invariant: bool = versionsAreBelowTheCounter and answerHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:55-65
  run incrementTest = start
    .then(increment(Left, 1)).expect(state.left.get(1) == 1 and invariant)
    .then(increment(Left, 1)).expect(state.left.get(1) == 2 and invariant)
    .then(increment(Left, 2)).expect(state.left.get(1) == 2 and state.left.get(2) == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:48-104
  run compareTest = start
    .then(compare(Left)).expect(state.answer == Compared(Same) and invariant)
    .then(increment(Left, 1))
    .then(compare(Left)).expect(state.answer == Compared(After) and invariant)
    .then(compare(Right)).expect(state.answer == Compared(Before) and invariant)
    .then(increment(Right, 2))
    .then(compare(Left)).expect(state.answer == Compared(Concurrent) and invariant)
    .then(compare(Right)).expect(state.answer == Compared(Concurrent) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:148-161
  run branchesTest = start
    .then(increment(Left, 1)).then(increment(Left, 2)).then(increment(Left, 2))
    .then(adopt(Right)).then(compare(Left)).expect(state.answer == Compared(Same) and invariant)
    .then(increment(Left, 3)).then(increment(Right, 2)).then(increment(Right, 2))
    .then(compare(Left)).expect(state.answer == Compared(Concurrent) and invariant)
    .then(compare(Right)).expect(state.answer == Compared(Concurrent) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:176-206
  run mergeTest = start
    .then(increment(Left, 1)).then(increment(Left, 2)).then(adopt(Right))
    .then(increment(Left, 3)).then(increment(Right, 2)).then(increment(Right, 2))
    .then(merge(Left)).expect(state.left.keys() == NODES and invariant)
    .then(compare(Right)).expect(state.answer == Compared(Before) and invariant)
    .then(merge(Left)).expect(invariant)
    .then(merge(Right)).expect(state.left == state.right and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/VersionVectorSpec.scala:208-241
  run mergeDisjointTest = start
    .then(increment(Left, 1)).then(increment(Left, 2)).then(increment(Right, 3))
    .then(merge(Left)).expect(state.left == Map(1 -> 1, 2 -> 2, 3 -> 3) and invariant)
    .then(compare(Left)).expect(state.answer == Compared(After) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:395-403
  run pruneTest = start
    .then(increment(Left, 1)).then(increment(Left, 2)).then(adopt(Right))
    .then(prune(Left, 1, 2)).expect(state.left == Map(2 -> 3) and invariant)
    .then(cleanup(Right, 1)).expect(state.right == Map(2 -> 2) and invariant)
    .then(cleanup(Right, 1)).expect(invariant)
    .then(prune(Left, 3, 3)).expect(state.left == Map(2 -> 3, 3 -> 4) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/VersionVector.scala:307-390
  run mergeZeroTest = start
    .then(create(Left, Map(1 -> 0))).then(create(Right, Map(3 -> 0)))
    .then(merge(Left)).expect(state.left == Map(1 -> 0, 3 -> 0) and invariant)
    .then(create(Left, Map(1 -> 0))).then(create(Right, Map(2 -> -1, 3 -> 0)))
    .then(merge(Left)).expect(state.left == state.right and invariant)
    .then(create(Left, Map(1 -> -1, 2 -> 0))).then(create(Right, Map(3 -> 0)))
    .then(merge(Left)).expect(state.left == Map(1 -> -1, 2 -> 0) and invariant)
    .then(merge(Right)).expect(state.right == state.left and invariant)
    .then(create(Right, Map(1 -> 0))).then(merge(Left)).expect(state.left == Map(1 -> 0, 2 -> 0) and invariant)
    .then(create(Right, Map(3 -> 0))).then(compare(Left)).expect(state.answer == Compared(Concurrent) and invariant)
    .then(increment(Right, 1)).then(merge(Left)).expect(state.left == Map(1 -> 1, 3 -> 0) and invariant)
    .then(create(Right, EMPTY)).then(create(Left, Map(1 -> 0)))
    .then(merge(Left)).expect(state.left == EMPTY and invariant)
    .then(create(Left, Map(1 -> 0))).then(merge(Right)).expect(state.right == Map(1 -> 0) and invariant)
    .then(create(Right, EMPTY)).then(create(Left, Map(1 -> -1, 2 -> 0)))
    .then(merge(Left)).expect(state.left == Map(1 -> -1, 2 -> 0) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantLowerVersionWinsTest = start.then(increment(Left, 1)).then(adopt(Right)).then(increment(Left, 1))
    .then(mutantLowerVersionWins(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantMissingNodeIsSameTest = start.then(increment(Left, 1)).then(mutantMissingNodeIsSame(Left))
    .expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantPruneKeepsNodeTest = start.then(increment(Left, 1)).then(mutantPruneKeepsNode(Left, 1, 2))
    .expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantPruneForgetsWriteTest = start.then(increment(Left, 1)).then(mutantPruneForgetsWrite(Left, 1, 2))
    .expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantZeroIsKeptTest = start.then(create(Left, Map(1 -> -1, 2 -> 0))).then(create(Right, Map(1 -> 0, 3 -> -1)))
    .then(mutantZeroIsKept(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantZeroOutlivesEmptyTest = start.then(create(Left, Map(1 -> 0))).then(mutantZeroIsKept(Left))
    .expect(not(answerHolds))
}
