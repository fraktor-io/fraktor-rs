// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which region takes a new shard, when the coordinator may move shards, and which shards one round moves,
// with the current strategy and with the deprecated one.
//
// `quint verify` proves the invariant by induction: one call in any state that has it leads to a state that has
// it. So no number of calls limits the proof. Runs and replays walk from `start`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:41-62, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:77-97, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:57-132, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:335-363
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:123-325, cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:58-271
// Differences: none.
module shard_allocation_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:81-87
  pure val REGIONS = 0.to(2)

  // fraktor-added: enough shards for both phases of a round.
  pure val SHARDS = 1.to(6)

  // fraktor-added: the places that a shard can have in its region.
  pure val PLACES = 0.to(5)

  // fraktor-added: fractions of all shards that a float holds exactly, in percent.
  pure val PERCENTS = Set(0, 25, 50, 100)

  // fraktor-added: limits of a round.
  pure val LIMITS = Set(0, 1, 2, 9)

  // fraktor-added: thresholds of the deprecated strategy.
  pure val THRESHOLDS = Set(1, 2)

  // fraktor-added: two versions, the old one and the new one.
  pure val VERSIONS = Set(1, 2)

  // fraktor-added: every status of a member.
  pure val STATUSES: Set[Status] = Set(Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed,
    PreparingForShutdown, ReadyForShutdown)

  // fraktor-added: the statuses of `cluster/src/main/scala/org/apache/pekko/cluster/Member.scala:243-251`.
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:44
  type Region = { status: Status, version: int, shards: List[int] }

  // fraktor-added: what the comparison of two regions reads.
  type Load = { status: Status, version: int, count: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:88-93
  type Other = { status: Status, sameDataCenter: bool, unreachable: bool }

  // fraktor-added: what the last call answered.
  type Answer = Nothing | Chosen(int) | Moved(Set[int])

  // fraktor-added: three regions of one data center, one more member, the shards that are moving, and the last answer.
  type State = { regions: List[Region], other: Other, inProgress: Set[int], answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | ChangeRegion({ region: int, status: Status, version: int })
    | ChangeOther({ status: Status, sameDataCenter: bool, unreachable: bool })
    | AddShard({ region: int, shard: int })
    | StartMoves
    | FinishMoves
    | Allocate
    | Rebalance({ absolute: int, percent: int })
    | RebalanceDeprecated({ threshold: int, maxSimultaneous: int })
    | MutantAllocateToOldVersion
    | MutantAllocateToLeaving
    | MutantRebalanceDuringUpdate({ absolute: int, percent: int })
    | MutantRebalanceAgainstUnreachable({ absolute: int, percent: int })
    | MutantRebalanceTwice({ absolute: int, percent: int })
    | MutantRebalanceWithoutLimit({ absolute: int, percent: int })
    | MutantDeprecatedAtThreshold({ threshold: int, maxSimultaneous: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:42
  pure def leaves(status: Status): bool = Set(Leaving, Exiting, Down).contains(status)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:41
  pure def joins(status: Status): bool = Set(Joining, WeaklyUp).contains(status)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:46-62
  pure def better(x: Load, y: Load): bool =
    if (x.status != y.status) (not(leaves(x.status)) and leaves(y.status))
    else if (x.version != y.version) x.version > y.version
    else x.count < y.count

  // fraktor-added: the comparison counts the shards and does not look at them.
  pure def loadsOf(regions: List[Region]): List[Load] = [
    { status: regions[0].status, version: regions[0].version, count: regions[0].shards.length() },
    { status: regions[1].status, version: regions[1].version, count: regions[1].shards.length() },
    { status: regions[2].status, version: regions[2].version, count: regions[2].shards.length() },
  ]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84
  pure def mostSuitable(loads: List[Load], order: List[int]): int =
    order.foldl(order[0], (best, i) => if (better(loads[i], loads[best])) i else best)

  // fraktor-added: `sorted` of LeastShardAllocationStrategy.scala:109 for regions that have a consistent order. For the others
  // fraktor-added: its documentation promises nothing, and the model takes the result of an insertion from the left:
  // fraktor-added: every region goes behind the last one that is not worse.
  pure def sortedRegions(loads: List[Load]): List[int] = {
    val first = if (better(loads[1], loads[0])) 1 else 0
    val second = 1 - first
    if (not(better(loads[2], loads[second]))) [first, second, 2]
    else if (not(better(loads[2], loads[first]))) [first, 2, second]
    else [2, first, second]
  }

  // fraktor-added: the place of a region in the order.
  pure def placeIn(order: List[int], region: int): int =
    if (order[0] == region) 0 else if (order[1] == region) 1 else 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:83-84
  pure def oneVersion(regions: List[Region]): bool =
    regions.indices().forall(i => regions[i].version == regions[0].version)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:88-93
  pure def nobodyInTheWay(regions: List[Region], other: Other): bool = and {
    not(other.sameDataCenter and (other.unreachable or joins(other.status))),
    regions.indices().forall(i => not(joins(regions[i].status))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:115
  pure def countShards(regions: List[Region]): int =
    regions.foldl(0, (count, region) => count + region.shards.length())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:118-120
  pure def optimalOf(regions: List[Region]): int =
    countShards(regions) / 3 + (if (countShards(regions) % 3 == 0) 0 else 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:63-64
  pure def limitOf(regions: List[Region], absolute: int, percent: int): int = {
    val count = countShards(regions)
    val relative = if (percent == 100) count else if (percent == 50) count / 2 else if (percent == 25) count / 4 else 0
    val lower = if (relative < absolute) relative else absolute
    if (lower < 1) 1 else lower
  }

  // fraktor-added: the shards of a region.
  pure def elements(shards: List[int]): Set[int] =
    SHARDS.filter(shard => PLACES.exists(place => place < shards.length() and shards[place] == shard))

  // fraktor-added: `selected.take(limit)`, where the sorted regions put their first shards into `selected` one after the
  // fraktor-added: other, and `counts` says how many each region puts.
  pure def selection(regions: List[Region], counts: List[int], limit: int): Set[int] = {
    val order = sortedRegions(loadsOf(regions))
    pure def ahead(region: int, other: int): int =
      if (placeIn(order, other) < placeIn(order, region)) counts[other] else 0
    pure def before(region: int): int = ahead(region, 0) + ahead(region, 1) + ahead(region, 2)
    SHARDS.filter(shard => REGIONS.exists(region => PLACES.exists(place => and {
      place < counts[region],
      before(region) + place < limit,
      regions[region].shards[place] == shard,
    })))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:66-79
  pure def excess(regions: List[Region], limit: int): Set[int] = {
    val optimal = optimalOf(regions)
    pure def above(region: int): int =
      if (regions[region].shards.length() > optimal) regions[region].shards.length() - optimal else 0
    selection(regions, [above(0), above(1), above(2)], limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:88-89
  pure def missing(regions: List[Region]): int = {
    val lowest = optimalOf(regions) - 1
    regions.foldl(0, (count, region) =>
      if (region.shards.length() < lowest) count + lowest - region.shards.length() else count)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:81-103
  pure def fillUp(regions: List[Region], limit: int): Set[int] = {
    val optimal = optimalOf(regions)
    val count = if (missing(regions) < limit) missing(regions) else limit
    pure def first(region: int): int =
      if (regions[region].shards.length() > 0 and regions[region].shards.length() >= optimal) 1 else 0
    selection(regions, [first(0), first(1), first(2)], count)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:112-130
  pure def roundOf(regions: List[Region], limit: int): Set[int] = {
    val first = excess(regions, limit)
    if (first != Set()) first else fillUp(regions, limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:347-351
  pure def mostMovable(regions: List[Region], inProgress: Set[int]): Set[int] = {
    val order = sortedRegions(loadsOf(regions))
    val movable = [
      elements(regions[0].shards).exclude(inProgress),
      elements(regions[1].shards).exclude(inProgress),
      elements(regions[2].shards).exclude(inProgress),
    ]
    val counts = [movable[0].size(), movable[1].size(), movable[2].size()]
    movable[order.foldl(order[0], (most, i) => if (counts[i] > counts[most]) i else most)]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:345-358
  pure def deprecatedRoundOf(regions: List[Region], inProgress: Set[int], threshold: int, free: int): Set[int] = {
    val most = mostMovable(regions, inProgress)
    val fewest = loadsOf(regions)[mostSuitable(loadsOf(regions), sortedRegions(loadsOf(regions)))].count
    val above = most.size() - fewest - threshold
    val step = if (above < threshold) above else threshold
    val count = if (step < free) step else free
    most.filter(shard => most.filter(other => other < shard).size() < count)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:352-357
  pure def leavesTheThreshold(s: State, shards: Set[int], threshold: int): bool = shards != Set() implies
    s.regions.indices().exists(i => {
      val movable = elements(s.regions[i].shards).exclude(s.inProgress)
      and {
        shards.subseteq(movable),
        movable.exclude(shards).forall(kept => shards.forall(shard => shard < kept)),
        s.regions.indices().exists(j => movable.size() - s.regions[j].shards.length() > threshold),
      }
    })

  // fraktor-added: a region without shards whose member is up.
  pure def emptyRegion(version: int): Region = { status: Up, version: version, shards: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:69-79
  pure val initial: State = {
    regions: [emptyRegion(1), emptyRegion(1), emptyRegion(1)],
    other: { status: Up, sameDataCenter: true, unreachable: false },
    inProgress: Set(),
    answer: Nothing,
  }

  // fraktor-added: every shard that a region has.
  pure def allShards(regions: List[Region]): Set[int] =
    elements(regions[0].shards).union(elements(regions[1].shards)).union(elements(regions[2].shards))

  // fraktor-added: what every call needs from the regions, and leaves behind: every shard is in one place.
  pure def hasOneHomePerShard(regions: List[Region]): bool = and {
    regions.length() == 3,
    REGIONS.forall(region => PLACES.forall(place => place < regions[region].shards.length() implies and {
      SHARDS.contains(regions[region].shards[place]),
      PLACES.forall(other => (place < other and other < regions[region].shards.length()) implies
        regions[region].shards[place] != regions[region].shards[other]),
      REGIONS.forall(later => region < later implies PLACES.forall(other =>
        other < regions[later].shards.length() implies
          regions[region].shards[place] != regions[later].shards[other])),
    })),
    REGIONS.forall(region => regions[region].shards.length() <= 6),
  }

  // fraktor-added: starts with three regions that have no shards.
  action start: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: any state that keeps the invariant, reachable or not: all shards in any order, cut into the shards of
  // fraktor-added: the three regions and the shards without a region, and any shards that are moving. The answer is the last
  // fraktor-added: round, because `startMoves` reads it. No other call reads the answer, and no call reads the last action.
  action anywhere: bool = {
    nondet first = SHARDS.oneOf()
    nondet second = SHARDS.exclude(Set(first)).oneOf()
    nondet third = SHARDS.exclude(Set(first, second)).oneOf()
    nondet fourth = SHARDS.exclude(Set(first, second, third)).oneOf()
    nondet fifth = SHARDS.exclude(Set(first, second, third, fourth)).oneOf()
    nondet sixth = SHARDS.exclude(Set(first, second, third, fourth, fifth)).oneOf()
    nondet cutOne = 0.to(6).oneOf()
    nondet cutTwo = 0.to(6).filter(cut => cutOne <= cut).oneOf()
    nondet cutThree = 0.to(6).filter(cut => cutTwo <= cut).oneOf()
    nondet statusOne = STATUSES.oneOf()
    nondet statusTwo = STATUSES.oneOf()
    nondet statusThree = STATUSES.oneOf()
    nondet versionOne = VERSIONS.oneOf()
    nondet versionTwo = VERSIONS.oneOf()
    nondet versionThree = VERSIONS.oneOf()
    nondet otherStatus = STATUSES.oneOf()
    nondet sameDataCenter = Set(true, false).oneOf()
    nondet unreachable = Set(true, false).oneOf()
    nondet inProgress = SHARDS.powerset().oneOf()
    nondet last = SHARDS.powerset().oneOf()
    val shards = [first, second, third, fourth, fifth, sixth]
    val regions = [
      { status: statusOne, version: versionOne, shards: shards.slice(0, cutOne) },
      { status: statusTwo, version: versionTwo, shards: shards.slice(cutOne, cutTwo) },
      { status: statusThree, version: versionThree, shards: shards.slice(cutTwo, cutThree) },
    ]
    val other = { status: otherStatus, sameDataCenter: sameDataCenter, unreachable: unreachable }
    val canMove = and {
      last.subseteq(allShards(regions)),
      last.intersect(inProgress) == Set(),
      oneVersion(regions),
      nobodyInTheWay(regions, other),
    }
    all {
      state' = {
        regions: regions,
        other: other,
        inProgress: inProgress,
        answer: if (canMove) Moved(last) else Nothing,
      },
      lastAction' = Init,
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // fraktor-added: a member changes its status or comes back with another version.
  action changeRegion(region: int, status: Status, version: int): bool = all {
    state' = {
      ...state,
      regions: state.regions.replaceAt(region, { ...state.regions[region], status: status, version: version }),
      answer: Nothing,
    },
    lastAction' = ChangeRegion({ region: region, status: status, version: version }),
  }

  // fraktor-added: the member without a region changes.
  action changeOther(status: Status, sameDataCenter: bool, unreachable: bool): bool = all {
    state' = {
      ...state,
      other: { status: status, sameDataCenter: sameDataCenter, unreachable: unreachable },
      answer: Nothing,
    },
    lastAction' = ChangeOther({ status: status, sameDataCenter: sameDataCenter, unreachable: unreachable }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:546
  action addShard(region: int, shard: int): bool = all {
    not(allShards(state.regions).contains(shard)),
    state' = {
      ...state,
      regions: state.regions.replaceAt(region,
        { ...state.regions[region], shards: state.regions[region].shards.append(shard) }),
      answer: Nothing,
    },
    lastAction' = AddShard({ region: region, shard: shard }),
  }

  // fraktor-added: the coordinator begins to move the shards of the last round.
  action startMoves: bool = all {
    state' = {
      ...state,
      inProgress: match state.answer {
        | Moved(shards) => state.inProgress.union(shards)
        | _ => state.inProgress
      },
      answer: Nothing,
    },
    lastAction' = StartMoves,
  }

  // fraktor-added: the shards that were moving have left their regions.
  action finishMoves: bool = all {
    state' = {
      ...state,
      regions: [0, 1, 2].foldl([], (regions, i) => regions.append(
        { ...state.regions[i], shards: state.regions[i].shards.select(shard => not(state.inProgress.contains(shard))) })),
      inProgress: Set(),
      answer: Nothing,
    },
    lastAction' = FinishMoves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:65-78
  action allocate: bool = all {
    state' = { ...state, answer: Chosen(mostSuitable(loadsOf(state.regions), [0, 1, 2])) },
    lastAction' = Allocate,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:105-130
  action rebalance(absolute: int, percent: int): bool = all {
    state' = {
      ...state,
      answer: Moved(
        if (state.inProgress != Set() or not(oneVersion(state.regions))
          or not(nobodyInTheWay(state.regions, state.other)) or countShards(state.regions) == 0) Set()
        else roundOf(state.regions, limitOf(state.regions, absolute, percent))),
    },
    lastAction' = Rebalance({ absolute: absolute, percent: percent }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:339-362
  action rebalanceDeprecated(threshold: int, maxSimultaneous: int): bool = all {
    state' = {
      ...state,
      answer: Moved(
        if (state.inProgress.size() >= maxSimultaneous or not(oneVersion(state.regions))
          or not(nobodyInTheWay(state.regions, state.other))) Set()
        else deprecatedRoundOf(state.regions, state.inProgress, threshold, maxSimultaneous - state.inProgress.size())),
    },
    lastAction' = RebalanceDeprecated({ threshold: threshold, maxSimultaneous: maxSimultaneous }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet region = REGIONS.oneOf()
    nondet status = STATUSES.oneOf()
    nondet version = VERSIONS.oneOf()
    nondet sameDataCenter = Set(true, false).oneOf()
    nondet unreachable = Set(true, false).oneOf()
    nondet shard = SHARDS.oneOf()
    nondet absolute = LIMITS.oneOf()
    nondet percent = PERCENTS.oneOf()
    nondet threshold = THRESHOLDS.oneOf()
    any {
      changeRegion(region, status, version),
      changeOther(status, sameDataCenter, unreachable),
      addShard(region, shard),
      startMoves,
      finishMoves,
      allocate,
      rebalance(absolute, percent),
      rebalanceDeprecated(threshold, absolute),
    }
  }

  // fraktor-added: the same walks with members that stay up, where rounds move shards.
  action stepOfRounds: bool = {
    nondet region = REGIONS.oneOf()
    nondet shard = SHARDS.oneOf()
    nondet absolute = LIMITS.oneOf()
    nondet percent = PERCENTS.oneOf()
    any {
      addShard(region, shard),
      addShard(0, shard),
      startMoves,
      finishMoves,
      allocate,
      rebalance(absolute, percent),
      rebalanceDeprecated(1, absolute),
      rebalanceDeprecated(2, absolute),
    }
  }

  // fraktor-added: negative control, a new shard for the region that is about to be updated.
  action mutantAllocateToOldVersion: bool = all {
    state.regions[0].status == state.regions[1].status and state.regions[0].version < state.regions[1].version,
    state' = { ...state, answer: Chosen(0) },
    lastAction' = MutantAllocateToOldVersion,
  }

  // fraktor-added: negative control, a new shard for a member that leaves.
  action mutantAllocateToLeaving: bool = all {
    leaves(state.regions[0].status) and not(leaves(state.regions[1].status)),
    state' = { ...state, answer: Chosen(0) },
    lastAction' = MutantAllocateToLeaving,
  }

  // fraktor-added: negative control, a round in the middle of a rolling update.
  action mutantRebalanceDuringUpdate(absolute: int, percent: int): bool = all {
    not(oneVersion(state.regions)),
    state' = { ...state, answer: Moved(roundOf(state.regions, limitOf(state.regions, absolute, percent))) },
    lastAction' = MutantRebalanceDuringUpdate({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a round that an unreachable member cannot confirm.
  action mutantRebalanceAgainstUnreachable(absolute: int, percent: int): bool = all {
    state.other.sameDataCenter and state.other.unreachable,
    state' = { ...state, answer: Moved(roundOf(state.regions, limitOf(state.regions, absolute, percent))) },
    lastAction' = MutantRebalanceAgainstUnreachable({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a second round before the first one has ended.
  action mutantRebalanceTwice(absolute: int, percent: int): bool = all {
    state.inProgress != Set(),
    state' = { ...state, answer: Moved(roundOf(state.regions, limitOf(state.regions, absolute, percent))) },
    lastAction' = MutantRebalanceTwice({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a round that moves more than its limit.
  action mutantRebalanceWithoutLimit(absolute: int, percent: int): bool = all {
    limitOf(state.regions, absolute, percent) < roundOf(state.regions, 9).size(),
    state' = { ...state, answer: Moved(roundOf(state.regions, 9)) },
    lastAction' = MutantRebalanceWithoutLimit({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a deprecated round that starts at the threshold and not above it.
  action mutantDeprecatedAtThreshold(threshold: int, maxSimultaneous: int): bool = all {
    state.inProgress.size() < maxSimultaneous,
    state' = {
      ...state,
      answer: Moved(deprecatedRoundOf(state.regions, state.inProgress, threshold, maxSimultaneous)
        .union(mostMovable(state.regions, state.inProgress).filter(shard =>
          mostMovable(state.regions, state.inProgress).forall(other => shard <= other)))),
    },
    lastAction' = MutantDeprecatedAtThreshold({ threshold: threshold, maxSimultaneous: maxSimultaneous }),
  }

  // fraktor-added: the shards of the last round.
  val moved: Set[int] = match state.answer {
    | Moved(shards) => shards
    | _ => Set()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:46-62
  val aNewShardAvoidsTheWorseRegion: bool = match state.answer {
    | Chosen(chosen) => {
        val home = state.regions[chosen]
        and {
          state.regions.indices().forall(i => i > chosen implies not(better(loadsOf(state.regions)[i], loadsOf(state.regions)[chosen]))),
          leaves(home.status) implies state.regions.indices().forall(i => leaves(state.regions[i].status)),
          state.regions.indices().forall(i => state.regions[i].status == home.status) implies
            state.regions.indices().forall(i => state.regions[i].version <= home.version),
        }
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:77-97
  val noRoundAtABadTime: bool = moved != Set() implies and {
    state.regions.indices().forall(i => state.regions[i].version == state.regions[0].version),
    state.regions.indices().forall(i => not(joins(state.regions[i].status))),
    state.other.sameDataCenter implies (not(state.other.unreachable) and not(joins(state.other.status))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:63-64
  val noRoundIsLongerThanItsLimit: bool = match lastAction {
    | Rebalance(call) => moved.size() <= limitOf(state.regions, call.absolute, call.percent)
    | MutantRebalanceWithoutLimit(call) => moved.size() <= limitOf(state.regions, call.absolute, call.percent)
    | RebalanceDeprecated(call) => and {
        moved.size() <= call.threshold,
        moved != Set() implies state.inProgress.size() + moved.size() <= call.maxSimultaneous,
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:105-107
  val oneRoundAtATime: bool = match lastAction {
    | Rebalance(call) => state.inProgress != Set() implies moved == Set()
    | MutantRebalanceTwice(call) => state.inProgress != Set() implies moved == Set()
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:347-350
  val onlyShardsWithAHomeMove: bool = and {
    moved.subseteq(allShards(state.regions)),
    moved.intersect(state.inProgress) == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:83-87
  val noRegionFallsTwoBelowTheOptimum: bool = match lastAction {
    | Rebalance(call) => state.regions.indices().forall(i => {
        val kept = elements(state.regions[i].shards).exclude(moved)
        kept.size() < state.regions[i].shards.length() implies 3 * (kept.size() + 1) >= countShards(state.regions)
      })
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:352-357
  val aDeprecatedRoundTakesTheSmallestOfOneRegion: bool = match lastAction {
    | RebalanceDeprecated(call) => leavesTheThreshold(state, moved, call.threshold)
    | MutantDeprecatedAtThreshold(call) => leavesTheThreshold(state, moved, call.threshold)
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:539-547
  val everyShardHasOneHome: bool = and {
    hasOneHomePerShard(state.regions),
    state.inProgress.subseteq(SHARDS),
    moved.subseteq(SHARDS),
  }

  // fraktor-added: everything that a coordinator can rely on.
  val invariant: bool = and {
    everyShardHasOneHome,
    aNewShardAvoidsTheWorseRegion,
    noRoundAtABadTime,
    noRoundIsLongerThanItsLimit,
    oneRoundAtATime,
    onlyShardsWithAHomeMove,
    noRegionFallsTwoBelowTheOptimum,
    aDeprecatedRoundTakesTheSmallestOfOneRegion,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:124-137
  run leastShardsTest = start
    .then(addShard(0, 1)).then(addShard(1, 2))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)
    .then(addShard(1, 3))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(2)) and invariant)
    .then(startMoves)
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(finishMoves).expect(state.regions[1].shards == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:168-176
  run secondPhaseTest = start
    .then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(1, 3)).then(addShard(1, 4))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(1)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:209-226
  run limitsTest = start
    .then(addShard(1, 1)).then(addShard(1, 2)).then(addShard(1, 3)).then(addShard(1, 4))
    .then(addShard(1, 5)).then(addShard(1, 6))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(1, 2, 3, 4)) and invariant)
    .then(rebalance(2, 100)).expect(state.answer == Moved(Set(1, 2)) and invariant)
    .then(rebalance(9, 50)).expect(state.answer == Moved(Set(1, 2, 3)) and invariant)
    .then(rebalance(0, 0)).expect(state.answer == Moved(Set(1)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:233-271
  run suitabilityTest = start
    .then(changeRegion(0, Leaving, 1)).then(changeRegion(1, Up, 1)).then(changeRegion(2, Up, 2)).then(addShard(2, 1))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)
    .then(changeRegion(2, Down, 2)).then(allocate).expect(state.answer == Chosen(1) and invariant)
    .then(changeRegion(1, Exiting, 1)).then(allocate).expect(state.answer == Chosen(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:50-54
  run inconsistentOrderTest = start
    .then(changeRegion(0, Joining, 1)).then(changeRegion(2, Up, 2))
    .then(allocate).expect(state.answer == Chosen(0) and invariant)
    .then(changeRegion(0, Up, 1)).then(changeRegion(1, Joining, 1))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:272-324
  run badTimesTest = start
    .then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(0, 3))
    .then(changeRegion(1, Up, 2)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeRegion(1, Joining, 1)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeRegion(1, Up, 1)).then(changeOther(Up, true, true))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeOther(WeaklyUp, true, false)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeOther(Joining, false, true)).then(rebalance(9, 100)).expect(state.answer == Moved(Set(1, 2)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:65-94
  run deprecatedThresholdTest = start
    .then(addShard(0, 3)).then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)
    .then(addShard(0, 1)).then(addShard(0, 2))
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set(1)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set(2)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:165-177
  run deprecatedLimitTest = start
    .then(addShard(1, 1)).then(addShard(1, 2)).then(addShard(1, 3)).then(addShard(1, 4)).then(addShard(1, 5))
    .then(rebalanceDeprecated(2, 9)).expect(state.answer == Moved(Set(1, 2)) and invariant)
    .then(rebalanceDeprecated(2, 1)).expect(state.answer == Moved(Set(1)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(2, 1)).expect(state.answer == Moved(Set()) and invariant)
    .then(rebalanceDeprecated(2, 2)).expect(state.answer == Moved(Set(2)) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantAllocateToOldVersionTest = start.then(changeRegion(1, Up, 2)).then(mutantAllocateToOldVersion)
    .expect(not(aNewShardAvoidsTheWorseRegion))

  // fraktor-added: this negative control breaks the contract.
  run mutantAllocateToLeavingTest = start.then(changeRegion(0, Leaving, 1)).then(mutantAllocateToLeaving)
    .expect(not(aNewShardAvoidsTheWorseRegion))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceDuringUpdateTest = start.then(addShard(0, 1)).then(addShard(0, 2)).then(changeRegion(1, Up, 2))
    .then(mutantRebalanceDuringUpdate(9, 100)).expect(not(noRoundAtABadTime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceAgainstUnreachableTest = start.then(addShard(0, 1)).then(addShard(0, 2))
    .then(changeOther(Up, true, true)).then(mutantRebalanceAgainstUnreachable(9, 100)).expect(not(noRoundAtABadTime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceTwiceTest = start.then(addShard(0, 1)).then(addShard(0, 2)).then(rebalance(9, 100))
    .then(startMoves).then(mutantRebalanceTwice(9, 100)).expect(not(oneRoundAtATime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceWithoutLimitTest = start.then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(0, 3))
    .then(mutantRebalanceWithoutLimit(1, 100)).expect(not(noRoundIsLongerThanItsLimit))

  // fraktor-added: this negative control breaks the contract.
  run mutantDeprecatedAtThresholdTest = start.then(addShard(0, 1)).then(addShard(0, 2))
    .then(mutantDeprecatedAtThreshold(2, 9)).expect(not(aDeprecatedRoundTakesTheSmallestOfOneRegion))
}
