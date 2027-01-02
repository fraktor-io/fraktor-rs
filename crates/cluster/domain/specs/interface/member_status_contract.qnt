// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Members of a cluster as their owner sees them: which changes of the status a member accepts, which
// of two members is older, which of two views of a member a merge keeps, and how nodes are ordered.
//
// The leader counts up from the number of the youngest member, so it can hand out the number of a member that
// is not up. The two then have the same age, and the address decides.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster/src/main/scala/org/apache/pekko/cluster/ClusterDaemon.scala:1486-1502, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:83-105, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:120-121, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:132-138, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:205-225, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:301-311, cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:352-356
// spec: cluster/src/test/scala/org/apache/pekko/cluster/MemberOrderingSpec.scala:64-101, cluster/src/test/scala/org/apache/pekko/cluster/GossipSpec.scala:127-139, cluster/src/multi-jvm/scala/org/apache/pekko/cluster/NodeMembershipSpec.scala:73-78
// Differences: none.
module member_status_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:121
  pure val NOT_UP_NUMBER = 2147483647

  // fraktor-added: a negative number, the first one a leader hands out, and the last two, of which the higher one is also the number of a member that is not up.
  pure val UP_NUMBERS = Set(-1, 1, 2147483646, 2147483647)

  // fraktor-added: host and port of a node, as its place in the order of the addresses.
  pure val ADDRESSES = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/test/scala/org/apache/pekko/cluster/MemberOrderingSpec.scala:98
  pure val UIDS = Set(-3, 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:243-251
  type Status =
    | Joining
    | WeaklyUp
    | Up
    | Leaving
    | Exiting
    | Down
    | Removed
    | PreparingForShutdown
    | ReadyForShutdown

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:121
  type Rise = NotUp | UpAt(int)

  // fraktor-added: the data center of `ClusterSettings.scala:43`, and any other one.
  type DataCenter = DefaultDc | OtherDc

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:34-39
  type Member = { address: int, uid: int, dataCenter: DataCenter, status: Status, rise: Rise }

  // fraktor-added: names one of the two members of the model.
  type Side = Left | Right

  // fraktor-added: how two nodes compare.
  type Place = Before | Same | After

  // fraktor-added: what the last call answered.
  type Answer =
    | Created
    | Copied({ was: Status, becomes: Status })
    | Refused({ was: Status, becomes: Status })
    | IsOlder(bool)
    | Kept(Side)
    | OtherDataCenter
    | Ordered(Place)

  // fraktor-added: two members and the last answer.
  type State = { left: Member, right: Member, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Join({ side: Side, address: int, uid: int, dataCenter: DataCenter })
    | ChangeStatus({ side: Side, status: Status })
    | MarkUp({ side: Side, upNumber: int })
    | CompareAge({ side: Side })
    | Merge({ side: Side })
    | CompareNodes({ side: Side })
    | MutantRemovedRises({ side: Side, status: Status })
    | MutantNotUpIsOldest({ side: Side })
    | MutantNotUpIsYoungest({ side: Side })
    | MutantUpBeatsDown({ side: Side })
    | MutantJoiningBeatsUp({ side: Side })
    | MutantTieOnUid({ side: Side })
    | MutantAgeAcrossDataCenters({ side: Side })
    | MutantUnsignedUid({ side: Side })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:120-121
  pure def joined(address: int, uid: int, dataCenter: DataCenter): Member =
    { address: address, uid: uid, dataCenter: dataCenter, status: Joining, rise: NotUp }

  // fraktor-added: two nodes that joined.
  pure val initial: State =
    { left: joined(1, 0, DefaultDc), right: joined(2, 0, DefaultDc), answer: Created }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:301-311
  pure def allowedTransitions(from: Status): Set[Status] = match from {
    | Joining => Set(WeaklyUp, Up, Leaving, Down, Removed)
    | WeaklyUp => Set(Up, Leaving, Down, Removed)
    | Up => Set(Leaving, Down, Removed, PreparingForShutdown)
    | Leaving => Set(Exiting, Down, Removed)
    | Down => Set(Removed)
    | Exiting => Set(Removed, Down)
    | PreparingForShutdown => Set(ReadyForShutdown, Removed, Leaving, Down)
    | ReadyForShutdown => Set(Removed, Leaving, Down)
    | Removed => Set()
  }

  // fraktor-added: the statuses in the reading direction of the table above, by their target.
  pure def mayPrecede(target: Status): Set[Status] = match target {
    | Joining => Set()
    | WeaklyUp => Set(Joining)
    | Up => Set(Joining, WeaklyUp)
    | Leaving => Set(Joining, WeaklyUp, Up, PreparingForShutdown, ReadyForShutdown)
    | Exiting => Set(Leaving)
    | Down => Set(Joining, WeaklyUp, Up, Leaving, Exiting, PreparingForShutdown, ReadyForShutdown)
    | Removed => Set(Joining, WeaklyUp, Up, Leaving, Exiting, Down, PreparingForShutdown, ReadyForShutdown)
    | PreparingForShutdown => Set(Up)
    | ReadyForShutdown => Set(PreparingForShutdown)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:121
  pure def upNumber(m: Member): int = match m.rise {
    | NotUp => NOT_UP_NUMBER
    | UpAt(n) => n
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:86-91
  pure def olderInOneDataCenter(a: Member, b: Member): bool =
    if (upNumber(a) == upNumber(b)) a.address < b.address else upNumber(a) < upNumber(b)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:211-223
  pure def firstWins(a: Status, b: Status): bool =
    if (a == Removed) true
    else if (b == Removed) false
    else if (a == ReadyForShutdown) true
    else if (b == ReadyForShutdown) false
    else if (a == Down) true
    else if (b == Down) false
    else if (a == Exiting) true
    else if (b == Exiting) false
    else if (a == Leaving) true
    else if (b == Leaving) false
    else if (a == Joining) false
    else if (b == Joining) true
    else if (a == WeaklyUp) false
    else if (b == WeaklyUp) true
    else a == PreparingForShutdown

  // fraktor-added: the same priority as one number, higher for the status that a merge keeps.
  pure def mergePriority(status: Status): int = match status {
    | Joining => 0
    | WeaklyUp => 1
    | Up => 2
    | PreparingForShutdown => 3
    | Leaving => 4
    | Exiting => 5
    | Down => 6
    | ReadyForShutdown => 7
    | Removed => 8
  }

  // fraktor-added: the other member of the model.
  pure def opposite(side: Side): Side = if (side == Left) Right else Left

  // fraktor-added: the member that a side names.
  pure def memberAt(s: State, side: Side): Member = if (side == Left) s.left else s.right

  // fraktor-added: the state with one member replaced.
  pure def withMember(s: State, side: Side, m: Member, answer: Answer): State =
    if (side == Left) { left: m, right: s.right, answer: answer } else { left: s.left, right: m, answer: answer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:94-101
  pure def changed(s: State, side: Side, m: Member, status: Status): State =
    if (m.status == status or allowedTransitions(m.status).contains(status))
      withMember(s, side, { ...m, status: status }, Copied({ was: m.status, becomes: status }))
    else { ...s, answer: Refused({ was: m.status, becomes: status }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:83-91
  pure def age(s: State, side: Side): Answer = {
    val a = memberAt(s, side)
    val b = memberAt(s, opposite(side))
    if (a.dataCenter != b.dataCenter) OtherDataCenter else IsOlder(olderInOneDataCenter(a, b))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:205-225
  pure def merged(s: State, side: Side): Answer = {
    val a = memberAt(s, side)
    val b = memberAt(s, opposite(side))
    if (a.status != b.status) Kept(if (firstWins(a.status, b.status)) side else opposite(side))
    else if (a.dataCenter != b.dataCenter) OtherDataCenter
    else Kept(if (olderInOneDataCenter(a, b)) side else opposite(side))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:352-356
  pure def ordered(s: State, side: Side): Answer = {
    val a = memberAt(s, side)
    val b = memberAt(s, opposite(side))
    if (a.address != b.address) Ordered(if (a.address < b.address) Before else After)
    else Ordered(if (a.uid < b.uid) Before else if (a.uid == b.uid) Same else After)
  }

  // fraktor-added: starts with two nodes that joined.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:120-121
  action join(side: Side, address: int, uid: int, dataCenter: DataCenter): bool = all {
    state' = withMember(state, side, joined(address, uid, dataCenter), Created),
    lastAction' = Join({ side: side, address: address, uid: uid, dataCenter: dataCenter }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:94-101
  action changeStatus(side: Side, status: Status): bool = all {
    state' = changed(state, side, memberAt(state, side), status),
    lastAction' = ChangeStatus({ side: side, status: status }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:103-105
  action markUp(side: Side, number: int): bool = all {
    state' = changed(state, side, { ...memberAt(state, side), rise: UpAt(number) }, Up),
    lastAction' = MarkUp({ side: side, upNumber: number }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:83-91
  action compareAge(side: Side): bool = all {
    state' = { ...state, answer: age(state, side) },
    lastAction' = CompareAge({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:205-225
  action merge(side: Side): bool = all {
    state' = { ...state, answer: merged(state, side) },
    lastAction' = Merge({ side: side }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:352-356
  action compareNodes(side: Side): bool = all {
    state' = { ...state, answer: ordered(state, side) },
    lastAction' = CompareNodes({ side: side }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet side = Set(Left, Right).oneOf()
    nondet address = ADDRESSES.oneOf()
    nondet uid = UIDS.oneOf()
    nondet dataCenter = Set(DefaultDc, OtherDc).oneOf()
    nondet status = Set(Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed,
      PreparingForShutdown, ReadyForShutdown).oneOf()
    nondet number = UP_NUMBERS.oneOf()
    any {
      join(side, address, uid, dataCenter),
      changeStatus(side, status),
      markUp(side, number),
      compareAge(side),
      merge(side),
      compareNodes(side),
    }
  }

  // fraktor-added: negative control, a removed member that comes up again.
  action mutantRemovedRises(side: Side): bool = {
    val m = memberAt(state, side)
    all {
      m.status == Removed,
      state' = withMember(state, side, { ...m, status: Up }, Copied({ was: Removed, becomes: Up })),
      lastAction' = MutantRemovedRises({ side: side, status: Up }),
    }
  }

  // fraktor-added: negative control, a member without a number that is older than one with a number.
  action mutantNotUpIsOldest(side: Side): bool = all {
    memberAt(state, side).rise == NotUp,
    upNumber(memberAt(state, opposite(side))) < NOT_UP_NUMBER,
    state' = { ...state, answer: IsOlder(true) },
    lastAction' = MutantNotUpIsOldest({ side: side }),
  }

  // fraktor-added: negative control, a member with the highest number that is older than one without a number, although its address is higher.
  action mutantNotUpIsYoungest(side: Side): bool = {
    val a = memberAt(state, side)
    val b = memberAt(state, opposite(side))
    all {
      a.rise == UpAt(NOT_UP_NUMBER) and b.rise == NotUp and a.address > b.address,
      state' = { ...state, answer: IsOlder(true) },
      lastAction' = MutantNotUpIsYoungest({ side: side }),
    }
  }

  // fraktor-added: negative control, a merge that forgets that a member is down.
  action mutantUpBeatsDown(side: Side): bool = all {
    memberAt(state, side).status == Up,
    memberAt(state, opposite(side)).status == Down,
    state' = { ...state, answer: Kept(side) },
    lastAction' = MutantUpBeatsDown({ side: side }),
  }

  // fraktor-added: negative control, a merge by the order in which the statuses are declared, read backwards.
  action mutantJoiningBeatsUp(side: Side): bool = all {
    memberAt(state, side).status == Joining,
    memberAt(state, opposite(side)).status == Up,
    state' = { ...state, answer: Kept(side) },
    lastAction' = MutantJoiningBeatsUp({ side: side }),
  }

  // fraktor-added: negative control, a tie of the age that the uid breaks.
  action mutantTieOnUid(side: Side): bool = {
    val a = memberAt(state, side)
    val b = memberAt(state, opposite(side))
    all {
      a.address == b.address and a.uid < b.uid and a.rise == b.rise,
      state' = { ...state, answer: IsOlder(true) },
      lastAction' = MutantTieOnUid({ side: side }),
    }
  }

  // fraktor-added: negative control, a comparison of members of two data centers.
  action mutantAgeAcrossDataCenters(side: Side): bool = {
    val a = memberAt(state, side)
    val b = memberAt(state, opposite(side))
    all {
      a.dataCenter != b.dataCenter,
      state' = { ...state, answer: IsOlder(olderInOneDataCenter(a, b)) },
      lastAction' = MutantAgeAcrossDataCenters({ side: side }),
    }
  }

  // fraktor-added: negative control, a negative uid that comes after every other one.
  action mutantUnsignedUid(side: Side): bool = {
    val a = memberAt(state, side)
    val b = memberAt(state, opposite(side))
    all {
      a.address == b.address and a.uid < 0 and b.uid >= 0,
      state' = { ...state, answer: Ordered(After) },
      lastAction' = MutantUnsignedUid({ side: side }),
    }
  }

  // fraktor-added: the member that called, and the one it was compared with.
  val caller: Side = match lastAction {
    | CompareAge(call) => call.side
    | Merge(call) => call.side
    | CompareNodes(call) => call.side
    | MutantNotUpIsOldest(call) => call.side
    | MutantNotUpIsYoungest(call) => call.side
    | MutantUpBeatsDown(call) => call.side
    | MutantJoiningBeatsUp(call) => call.side
    | MutantTieOnUid(call) => call.side
    | MutantAgeAcrossDataCenters(call) => call.side
    | MutantUnsignedUid(call) => call.side
    | _ => Left
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:98
  val statusChangesFollowTheTable: bool = match state.answer {
    | Copied(change) => change.was == change.becomes or mayPrecede(change.becomes).contains(change.was)
    | Refused(change) => change.was != change.becomes and not(mayPrecede(change.becomes).contains(change.was))
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:88-91
  val olderMeansLowerNumberThenAddress: bool = {
    val a = memberAt(state, caller)
    val b = memberAt(state, opposite(caller))
    match state.answer {
      | IsOlder(older) => and {
          a.dataCenter == b.dataCenter,
          older iff (upNumber(a) < upNumber(b) or (upNumber(a) == upNumber(b) and a.address < b.address)),
        }
      | OtherDataCenter => a.dataCenter != b.dataCenter
      | _ => true
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:201-204
  val mergeKeepsTheFurthestStatus: bool = match state.answer {
    | Kept(side) => {
        val kept = memberAt(state, side)
        val dropped = memberAt(state, opposite(side))
        or {
          mergePriority(kept.status) > mergePriority(dropped.status),
          and {
            kept.status == dropped.status,
            kept.dataCenter == dropped.dataCenter,
            upNumber(kept) <= upNumber(dropped),
            upNumber(kept) == upNumber(dropped) implies kept.address <= dropped.address,
          },
        }
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/test/scala/org/apache/pekko/cluster/MemberOrderingSpec.scala:96-101
  val nodesOrderByAddressThenSignedUid: bool = {
    val a = memberAt(state, caller)
    val b = memberAt(state, opposite(caller))
    match state.answer {
      | Ordered(place) => and {
          place == Before iff (a.address < b.address or (a.address == b.address and a.uid < b.uid)),
          place == Same iff (a.address == b.address and a.uid == b.uid),
        }
      | _ => true
    }
  }

  // fraktor-added: everything that a caller can rely on.
  val invariant: bool = and {
    statusChangesFollowTheTable,
    olderMeansLowerNumberThenAddress,
    mergeKeepsTheFurthestStatus,
    nodesOrderByAddressThenSignedUid,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:301-311
  run lifecycleTest = init
    .then(changeStatus(Left, WeaklyUp)).expect(state.left.status == WeaklyUp and invariant)
    .then(markUp(Left, 1)).expect(state.left.status == Up and state.left.rise == UpAt(1) and invariant)
    .then(changeStatus(Left, Leaving)).expect(state.left.status == Leaving and invariant)
    .then(changeStatus(Left, Exiting)).expect(state.left.status == Exiting and invariant)
    .then(changeStatus(Left, Removed)).expect(state.left.status == Removed and invariant)
    .then(changeStatus(Left, Removed)).expect(state.left.status == Removed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:301-311
  run shutdownTest = init
    .then(markUp(Left, 1))
    .then(changeStatus(Left, ReadyForShutdown)).expect(state.left.status == Up and invariant)
    .then(changeStatus(Left, PreparingForShutdown)).expect(state.left.status == PreparingForShutdown and invariant)
    .then(changeStatus(Left, ReadyForShutdown)).expect(state.left.status == ReadyForShutdown and invariant)
    .then(changeStatus(Left, Up)).expect(state.left.status == ReadyForShutdown and invariant)
    .then(changeStatus(Left, Leaving)).expect(state.left.status == Leaving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:97-98
  run refusedChangeKeepsTheMemberTest = init
    .then(changeStatus(Left, Removed))
    .then(changeStatus(Left, Up))
    .expect(state.left.status == Removed and state.answer == Refused({ was: Removed, becomes: Up }) and invariant)
    .then(markUp(Left, 2)).expect(state.left.rise == NotUp and state.left.status == Removed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/multi-jvm/scala/org/apache/pekko/cluster/NodeMembershipSpec.scala:73-78
  run ageTest = init
    .then(compareAge(Left)).expect(state.answer == IsOlder(true) and invariant)
    .then(compareAge(Right)).expect(state.answer == IsOlder(false) and invariant)
    .then(markUp(Right, 2147483646))
    .then(compareAge(Left)).expect(state.answer == IsOlder(false) and invariant)
    .then(compareAge(Right)).expect(state.answer == IsOlder(true) and invariant)
    .then(markUp(Left, 1))
    .then(compareAge(Left)).expect(state.answer == IsOlder(true) and invariant)
    .then(markUp(Right, 1))
    .then(compareAge(Right)).expect(state.answer == IsOlder(false) and invariant)
    .then(markUp(Right, -1))
    .then(compareAge(Right)).expect(state.answer == IsOlder(true) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/ClusterDaemon.scala:1486-1502
  run highestNumberTest = init
    .then(markUp(Right, 2147483646))
    .then(compareAge(Right)).expect(state.answer == IsOlder(true) and invariant)
    .then(join(Right, 2, 0, DefaultDc))
    .then(markUp(Right, NOT_UP_NUMBER)).expect(state.right.status == Up and state.right.rise == UpAt(NOT_UP_NUMBER) and invariant)
    .then(compareAge(Right)).expect(state.answer == IsOlder(false) and invariant)
    .then(compareAge(Left)).expect(state.answer == IsOlder(true) and invariant)
    .then(markUp(Left, NOT_UP_NUMBER)).then(compareAge(Left)).expect(state.answer == IsOlder(true) and invariant)
    .then(compareAge(Right)).expect(state.answer == IsOlder(false) and invariant)
    .then(merge(Right)).expect(state.answer == Kept(Left) and invariant)
    .then(join(Right, 2, 0, DefaultDc))
    .then(compareAge(Left)).expect(state.answer == IsOlder(true) and invariant)
    .then(markUp(Right, 2147483646))
    .then(compareAge(Left)).expect(state.answer == IsOlder(false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:84-87
  run dataCentersTest = init
    .then(join(Right, 2, 0, OtherDc))
    .then(compareAge(Left)).expect(state.answer == OtherDataCenter and invariant)
    .then(merge(Left)).expect(state.answer == OtherDataCenter and invariant)
    .then(markUp(Right, 1))
    .then(merge(Left)).expect(state.answer == Kept(Right) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/test/scala/org/apache/pekko/cluster/GossipSpec.scala:127-139
  run mergeTest = init
    .then(join(Right, 1, 0, DefaultDc))
    .then(markUp(Left, 1)).then(merge(Left)).expect(state.answer == Kept(Left) and invariant)
    .then(markUp(Right, 2)).then(merge(Right)).expect(state.answer == Kept(Left) and invariant)
    .then(changeStatus(Right, PreparingForShutdown)).then(merge(Left)).expect(state.answer == Kept(Right) and invariant)
    .then(changeStatus(Left, Leaving)).then(merge(Left)).expect(state.answer == Kept(Left) and invariant)
    .then(changeStatus(Right, ReadyForShutdown)).then(merge(Left)).expect(state.answer == Kept(Right) and invariant)
    .then(changeStatus(Left, Down)).then(merge(Left)).expect(state.answer == Kept(Right) and invariant)
    .then(changeStatus(Left, Removed)).then(merge(Left)).expect(state.answer == Kept(Left) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster/src/test/scala/org/apache/pekko/cluster/MemberOrderingSpec.scala:92-101
  run nodeOrderTest = init
    .then(join(Right, 1, -3, DefaultDc))
    .then(compareNodes(Left)).expect(state.answer == Ordered(After) and invariant)
    .then(compareNodes(Right)).expect(state.answer == Ordered(Before) and invariant)
    .then(compareAge(Left)).expect(state.answer == IsOlder(false) and invariant)
    .then(compareAge(Right)).expect(state.answer == IsOlder(false) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantRemovedRisesTest = init.then(changeStatus(Left, Removed)).then(mutantRemovedRises(Left))
    .expect(not(statusChangesFollowTheTable))

  // fraktor-added: this negative control breaks the contract.
  run mutantNotUpIsOldestTest = init.then(markUp(Right, 1)).then(mutantNotUpIsOldest(Left))
    .expect(not(olderMeansLowerNumberThenAddress))

  // fraktor-added: this negative control breaks the contract.
  run mutantNotUpIsYoungestTest = init.then(markUp(Right, NOT_UP_NUMBER)).then(mutantNotUpIsYoungest(Right))
    .expect(not(olderMeansLowerNumberThenAddress))

  // fraktor-added: this negative control breaks the contract.
  run mutantUpBeatsDownTest = init.then(markUp(Left, 1)).then(changeStatus(Right, Down))
    .then(mutantUpBeatsDown(Left)).expect(not(mergeKeepsTheFurthestStatus))

  // fraktor-added: this negative control breaks the contract.
  run mutantJoiningBeatsUpTest = init.then(markUp(Right, 1)).then(mutantJoiningBeatsUp(Left))
    .expect(not(mergeKeepsTheFurthestStatus))

  // fraktor-added: this negative control breaks the contract.
  run mutantTieOnUidTest = init.then(join(Right, 1, -3, DefaultDc)).then(mutantTieOnUid(Right))
    .expect(not(olderMeansLowerNumberThenAddress))

  // fraktor-added: this negative control breaks the contract.
  run mutantAgeAcrossDataCentersTest = init.then(join(Right, 2, 0, OtherDc)).then(mutantAgeAcrossDataCenters(Left))
    .expect(not(olderMeansLowerNumberThenAddress))

  // fraktor-added: this negative control breaks the contract.
  run mutantUnsignedUidTest = init.then(join(Right, 1, -3, DefaultDc)).then(mutantUnsignedUid(Right))
    .expect(not(nodesOrderByAddressThenSignedUid))
}
