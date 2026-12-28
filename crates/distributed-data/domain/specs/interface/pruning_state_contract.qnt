// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How far the data of a removed node is pruned: the owner starts it and collects who has seen that, a merge
// keeps the furthest state, and a finished pruning is forgotten when its time has come.
//
// The order of addresses decides between two owners. If two incarnations of one address own the pruning, it
// does not decide, and each side of a merge keeps its own state.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:28-37, distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:48-60, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:132-138
// spec: distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:32-62
// Differences: none.
module pruning_state_contract {
  // fraktor-added: three nodes, by the place of their address in `Member.addressOrdering`.
  pure val ADDRESSES = Set(1, 2, 3)

  // fraktor-added: two incarnations of a node.
  pure val UIDS = Set(1, 2)

  // fraktor-added: when a finished pruning becomes obsolete, and when somebody asks.
  pure val TIMES = Set(-1, 99, 100)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:28
  type Owner = { address: int, uid: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:28-35
  type Pruning = Initialized({ owner: Owner, seen: Set[int] }) | Performed(int)

  // fraktor-added: names one of the two states of the model.
  type Side = Left | Right

  // fraktor-added: what the last call answered. A change keeps the state that it started from.
  type Answer =
    | Created
    | Changed({ was: Pruning, changed: bool })
    | IsObsolete(bool)

  // fraktor-added: two states of one pruning and the last answer.
  type State = { left: Pruning, right: Pruning, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Initialize({ side: Side, address: int, uid: int })
    | Perform({ side: Side, obsoleteTime: int })
    | AddSeen({ side: Side, address: int })
    | Merge({ side: Side })
    | AskObsolete({ side: Side, now: int })
    | MutantInitializedWins({ side: Side })
    | MutantEarlierTimeWins({ side: Side })
    | MutantHigherAddressWins({ side: Side })
    | MutantUidDecides({ side: Side })
    | MutantSeenIsNotJoined({ side: Side })
    | MutantOwnerIsSeen({ side: Side, address: int })
    | MutantObsoleteOnlyLater({ side: Side, now: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:47-48
  pure val initial: State = {
    left: Initialized({ owner: { address: 1, uid: 1 }, seen: Set() }),
    right: Initialized({ owner: { address: 2, uid: 1 }, seen: Set() }),
    answer: Created,
  }

  // fraktor-added: the other state of the model.
  pure def opposite(side: Side): Side = if (side == Left) Right else Left

  // fraktor-added: the state that a side names.
  pure def pruningAt(s: State, side: Side): Pruning = if (side == Left) s.left else s.right

  // fraktor-added: the state after one side changed.
  pure def withPruning(s: State, side: Side, now: Pruning, answer: Answer): State =
    if (side == Left) { left: now, right: s.right, answer: answer }
    else { left: s.left, right: now, answer: answer }

  // fraktor-added: the state after a call that may change one side.
  pure def changedTo(s: State, side: Side, now: Pruning): State =
    withPruning(s, side, now, Changed({ was: pruningAt(s, side), changed: pruningAt(s, side) != now }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:48-60
  pure def merged(mine: Pruning, theirs: Pruning): Pruning = match mine {
    | Performed(m) => match theirs {
        | Performed(t) => if (m >= t) mine else theirs
        | Initialized(t) => mine
      }
    | Initialized(m) => match theirs {
        | Performed(t) => theirs
        | Initialized(t) =>
            if (m.owner == t.owner) Initialized({ owner: m.owner, seen: m.seen.union(t.seen) })
            else if (m.owner.address > t.owner.address) theirs
            else mine
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:29-37
  pure def seenBy(p: Pruning, address: int): Pruning = match p {
    | Initialized(i) =>
        if (i.seen.contains(address) or i.owner.address == address) p
        else Initialized({ owner: i.owner, seen: i.seen.union(Set(address)) })
    | Performed(_) => p
  }

  // fraktor-added: whether pruning is finished.
  pure def isPerformed(p: Pruning): bool = match p {
    | Performed(_) => true
    | Initialized(_) => false
  }

  // fraktor-added: when a finished pruning becomes obsolete.
  pure def timeOf(p: Pruning): Set[int] = match p {
    | Performed(time) => Set(time)
    | Initialized(_) => Set()
  }

  // fraktor-added: who owns a pruning that is not finished.
  pure def ownerOf(p: Pruning): Set[Owner] = match p {
    | Performed(_) => Set()
    | Initialized(i) => Set(i.owner)
  }

  // fraktor-added: who has seen a pruning that is not finished.
  pure def seenOf(p: Pruning): Set[int] = match p {
    | Performed(_) => Set()
    | Initialized(i) => i.seen
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:34-62
  pure def mergeHolds(s: State, side: Side): bool = match s.answer {
    | Changed(change) => {
        val now = pruningAt(s, side)
        val was = change.was
        val theirs = pruningAt(s, opposite(side))
        and {
          change.changed iff now != was,
          isPerformed(now) iff (isPerformed(was) or isPerformed(theirs)),
          timeOf(now).subseteq(timeOf(was).union(timeOf(theirs))),
          timeOf(now).forall(time => timeOf(was).union(timeOf(theirs)).forall(other => other <= time)),
          not(isPerformed(now)) implies and {
            ownerOf(now).subseteq(ownerOf(was).union(ownerOf(theirs))),
            ownerOf(now).forall(owner =>
              ownerOf(was).union(ownerOf(theirs)).forall(other => owner.address <= other.address)),
            ownerOf(was) == ownerOf(theirs) implies seenOf(now) == seenOf(was).union(seenOf(theirs)),
            ownerOf(was) != ownerOf(theirs) implies (now == was or now == theirs),
            ownerOf(was).exists(mine => ownerOf(theirs).exists(other =>
              mine != other and mine.address == other.address)) implies now == was,
          },
        }
      }
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:29-37
  pure def seenHolds(s: State, side: Side, address: int): bool = match s.answer {
    | Changed(change) => {
        val now = pruningAt(s, side)
        and {
          change.changed iff now != change.was,
          ownerOf(now) == ownerOf(change.was) and timeOf(now) == timeOf(change.was),
          seenOf(now) == seenOf(change.was).union(ownerOf(now).filter(owner => owner.address != address)
            .map(owner => address)),
        }
      }
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:36
  pure def obsoleteHolds(s: State, side: Side, now: int): bool = match s.answer {
    | IsObsolete(obsolete) => timeOf(pruningAt(s, side)).exists(time => obsolete iff now >= time)
    | _ => false
  }

  // fraktor-added: starts with two owners.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:28
  action initialize(side: Side, address: int, uid: int): bool = all {
    state' = withPruning(state, side,
      Initialized({ owner: { address: address, uid: uid }, seen: Set() }), Created),
    lastAction' = Initialize({ side: side, address: address, uid: uid }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:35
  action perform(side: Side, obsoleteTime: int): bool = all {
    state' = withPruning(state, side, Performed(obsoleteTime), Created),
    lastAction' = Perform({ side: side, obsoleteTime: obsoleteTime }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:29-37
  action addSeen(side: Side, address: int): bool = all {
    state' = changedTo(state, side, seenBy(pruningAt(state, side), address)),
    lastAction' = AddSeen({ side: side, address: address }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:48-60
  action merge(side: Side): bool = all {
    state' = changedTo(state, side, merged(pruningAt(state, side), pruningAt(state, opposite(side)))),
    lastAction' = Merge({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:36
  action askObsolete(side: Side, now: int): bool = match pruningAt(state, side) {
    | Performed(obsoleteTime) => all {
        state' = { ...state, answer: IsObsolete(obsoleteTime <= now) },
        lastAction' = AskObsolete({ side: side, now: now }),
      }
    | Initialized(_) => all { false, state' = state, lastAction' = lastAction }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet side = Set(Left, Right).oneOf()
    nondet address = ADDRESSES.oneOf()
    nondet uid = UIDS.oneOf()
    nondet time = TIMES.oneOf()
    any {
      initialize(side, address, uid),
      perform(side, time),
      addSeen(side, address),
      merge(side),
      askObsolete(side, time),
    }
  }

  // fraktor-added: negative control, a merge that starts a finished pruning again.
  action mutantInitializedWins(side: Side): bool = all {
    isPerformed(pruningAt(state, side)) and not(isPerformed(pruningAt(state, opposite(side)))),
    state' = changedTo(state, side, pruningAt(state, opposite(side))),
    lastAction' = MutantInitializedWins({ side: side }),
  }

  // fraktor-added: negative control, a merge that forgets a finished pruning too early.
  action mutantEarlierTimeWins(side: Side): bool = all {
    timeOf(pruningAt(state, side)).exists(mine =>
      timeOf(pruningAt(state, opposite(side))).exists(theirs => mine > theirs)),
    state' = changedTo(state, side, pruningAt(state, opposite(side))),
    lastAction' = MutantEarlierTimeWins({ side: side }),
  }

  // fraktor-added: negative control, a merge that keeps the owner with the higher address.
  action mutantHigherAddressWins(side: Side): bool = all {
    ownerOf(pruningAt(state, side)).exists(mine =>
      ownerOf(pruningAt(state, opposite(side))).exists(theirs => mine.address < theirs.address)),
    state' = changedTo(state, side, pruningAt(state, opposite(side))),
    lastAction' = MutantHigherAddressWins({ side: side }),
  }

  // fraktor-added: negative control, a merge in which the uid decides between two owners of one address.
  action mutantUidDecides(side: Side): bool = all {
    ownerOf(pruningAt(state, side)).exists(mine =>
      ownerOf(pruningAt(state, opposite(side))).exists(theirs =>
        mine.address == theirs.address and mine.uid > theirs.uid)),
    state' = changedTo(state, side, pruningAt(state, opposite(side))),
    lastAction' = MutantUidDecides({ side: side }),
  }

  // fraktor-added: negative control, a merge that forgets who has seen the other state.
  action mutantSeenIsNotJoined(side: Side): bool = all {
    ownerOf(pruningAt(state, side)) == ownerOf(pruningAt(state, opposite(side))),
    not(seenOf(pruningAt(state, opposite(side))).subseteq(seenOf(pruningAt(state, side)))),
    state' = changedTo(state, side, pruningAt(state, side)),
    lastAction' = MutantSeenIsNotJoined({ side: side }),
  }

  // fraktor-added: negative control, an owner that counts itself among those who have seen the pruning.
  action mutantOwnerIsSeen(side: Side, address: int): bool = all {
    ownerOf(pruningAt(state, side)).exists(owner => owner.address == address),
    state' = changedTo(state, side, match pruningAt(state, side) {
      | Initialized(i) => Initialized({ owner: i.owner, seen: i.seen.union(Set(address)) })
      | Performed(time) => Performed(time)
    }),
    lastAction' = MutantOwnerIsSeen({ side: side, address: address }),
  }

  // fraktor-added: negative control, a finished pruning that is still kept at its obsolete time.
  action mutantObsoleteOnlyLater(side: Side, now: int): bool = all {
    timeOf(pruningAt(state, side)).contains(now),
    state' = { ...state, answer: IsObsolete(false) },
    lastAction' = MutantObsoleteOnlyLater({ side: side, now: now }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:30
  val ownerIsNeverSeen: bool = and {
    ownerOf(state.left).forall(owner => not(state.left.seenOf().contains(owner.address))),
    ownerOf(state.right).forall(owner => not(state.right.seenOf().contains(owner.address))),
  }

  // fraktor-added: what the last call promises.
  val answerHolds: bool = match lastAction {
    | Merge(call) => mergeHolds(state, call.side)
    | AddSeen(call) => seenHolds(state, call.side, call.address)
    | AskObsolete(call) => obsoleteHolds(state, call.side, call.now)
    | MutantInitializedWins(call) => mergeHolds(state, call.side)
    | MutantEarlierTimeWins(call) => mergeHolds(state, call.side)
    | MutantHigherAddressWins(call) => mergeHolds(state, call.side)
    | MutantUidDecides(call) => mergeHolds(state, call.side)
    | MutantSeenIsNotJoined(call) => mergeHolds(state, call.side)
    | MutantOwnerIsSeen(call) => seenHolds(state, call.side, call.address)
    | MutantObsoleteOnlyLater(call) => obsoleteHolds(state, call.side, call.now)
    | _ => state.answer == Created
  }

  // fraktor-added: everything that a caller can rely on.
  val invariant: bool = ownerIsNeverSeen and answerHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:34-44
  run mergeStateTest = init
    .then(perform(Right, 100)).then(merge(Left)).expect(state.left == Performed(100) and invariant)
    .then(initialize(Left, 1, 1)).then(merge(Right)).expect(state.right == Performed(100) and invariant)
    .then(perform(Left, 99)).then(merge(Right)).expect(state.right == Performed(100) and invariant)
    .then(merge(Left)).expect(state.left == Performed(100) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:46-52
  run mergeOwnerTest = init
    .then(merge(Left)).expect(ownerOf(state.left) == Set({ address: 1, uid: 1 }) and invariant)
    .then(merge(Right)).expect(ownerOf(state.right) == Set({ address: 1, uid: 1 }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/PruningStateSpec.scala:54-60
  run mergeSeenTest = init
    .then(initialize(Right, 1, 1)).then(addSeen(Left, 2)).then(addSeen(Right, 3))
    .then(merge(Left)).expect(seenOf(state.left) == Set(2, 3) and invariant)
    .then(merge(Right)).expect(seenOf(state.right) == Set(2, 3) and invariant)
    .then(merge(Right)).expect(state.left == state.right and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:29-37
  run addSeenTest = init
    .then(addSeen(Left, 1)).expect(seenOf(state.left) == Set() and invariant)
    .then(addSeen(Left, 2)).expect(seenOf(state.left) == Set(2) and invariant)
    .then(addSeen(Left, 2)).expect(seenOf(state.left) == Set(2) and invariant)
    .then(perform(Left, 100)).then(addSeen(Left, 2)).expect(state.left == Performed(100) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:36
  run obsoleteTest = init
    .then(perform(Left, 100))
    .then(askObsolete(Left, 99)).expect(state.answer == IsObsolete(false) and invariant)
    .then(askObsolete(Left, 100)).expect(state.answer == IsObsolete(true) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/PruningState.scala:56-59
  run sameAddressTest = init
    .then(initialize(Left, 1, 2)).then(initialize(Right, 1, 1)).then(addSeen(Right, 3))
    .then(merge(Left)).expect(ownerOf(state.left) == Set({ address: 1, uid: 2 }) and invariant)
    .then(merge(Right)).expect(ownerOf(state.right) == Set({ address: 1, uid: 1 }) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantInitializedWinsTest = init.then(perform(Left, 100)).then(mutantInitializedWins(Left))
    .expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantEarlierTimeWinsTest = init.then(perform(Left, 100)).then(perform(Right, 99))
    .then(mutantEarlierTimeWins(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantHigherAddressWinsTest = init.then(mutantHigherAddressWins(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantUidDecidesTest = init.then(initialize(Left, 2, 2)).then(mutantUidDecides(Left))
    .expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantSeenIsNotJoinedTest = init.then(initialize(Left, 2, 1)).then(addSeen(Right, 3))
    .then(mutantSeenIsNotJoined(Left)).expect(not(answerHolds))

  // fraktor-added: this negative control breaks the contract.
  run mutantOwnerIsSeenTest = init.then(mutantOwnerIsSeen(Left, 1))
    .expect(not(answerHolds) and not(ownerIsNeverSeen))

  // fraktor-added: this negative control breaks the contract.
  run mutantObsoleteOnlyLaterTest = init.then(perform(Left, 100)).then(mutantObsoleteOnlyLater(Left, 100))
    .expect(not(answerHolds))
}
