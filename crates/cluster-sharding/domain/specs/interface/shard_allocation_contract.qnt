// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which region takes a new shard, when the coordinator may move shards, and which shards one round moves,
// with the current strategy and with the deprecated one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:41-62, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:77-97, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:57-132, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:335-363
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:123-325, cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:58-271
// Differences: none.
module shard_allocation_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:81-87
  pure val REGIONS = 0.to(2)

  // fraktor-added: enough shards for both phases of a round.
  pure val SHARDS = 1.to(9)

  // fraktor-added: fractions of all shards that a float holds exactly, in percent.
  pure val PERCENTS = Set(0, 25, 50, 100)

  // fraktor-added: limits of a round.
  pure val LIMITS = Set(0, 1, 2, 9)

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
  pure def better(x: Region, y: Region): bool =
    if (x.status != y.status) (not(leaves(x.status)) and leaves(y.status))
    else if (x.version != y.version) x.version > y.version
    else x.shards.length() < y.shards.length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84
  pure def mostSuitable(regions: List[Region], order: List[int]): int =
    order.foldl(order[0], (best, i) => if (better(regions[i], regions[best])) i else best)

  // fraktor-added: the first elements of a list.
  pure def take(l: List[int], count: int): List[int] =
    if (count >= l.length()) l else l.slice(0, count)

  // fraktor-added: how many of the sorted regions stay before region i: all up to the last one that is not worse.
  pure def placeOf(regions: List[Region], sorted: List[int], i: int): int =
    sorted.foldl({ seen: 0, place: 0 }, (acc, other) => {
      seen: acc.seen + 1,
      place: if (better(regions[i], regions[other])) acc.place else acc.seen + 1,
    }).place

  // fraktor-added: `sorted` of LeastShardAllocationStrategy.scala:109 for regions that have a consistent order. For the others
  // fraktor-added: its documentation promises nothing, and the model takes the result of an insertion from the left.
  pure def sortedRegions(regions: List[Region]): List[int] =
    [0, 1, 2].foldl([], (sorted, i) => {
      val place = placeOf(regions, sorted, i)
      take(sorted, place).append(i).concat(sorted.slice(place, sorted.length()))
    })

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
    val relative = percent * countShards(regions) / 100
    val lower = if (relative < absolute) relative else absolute
    if (lower < 1) 1 else lower
  }

  // fraktor-added: the elements of a list.
  pure def elements(l: List[int]): Set[int] = l.indices().map(i => l[i])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:66-79
  pure def excess(regions: List[Region], limit: int): Set[int] = {
    val optimal = optimalOf(regions)
    elements(take(sortedRegions(regions).foldl([], (selected, i) => {
      val shards = regions[i].shards
      if (shards.length() > optimal) selected.concat(take(shards, shards.length() - optimal)) else selected
    }), limit))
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
    elements(take(sortedRegions(regions).foldl([], (selected, i) => {
      val shards = regions[i].shards
      if (shards.length() > 0 and shards.length() >= optimal) selected.append(shards[0]) else selected
    }), count))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:112-130
  pure def roundOf(regions: List[Region], limit: int): Set[int] = {
    val first = excess(regions, limit)
    if (first != Set()) first else fillUp(regions, limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:347-351
  pure def mostMovable(regions: List[Region], inProgress: Set[int]): Set[int] =
    sortedRegions(regions).foldl(Set(), (most, i) => {
      val movable = elements(regions[i].shards).exclude(inProgress)
      if (movable.size() > most.size()) movable else most
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:345-358
  pure def deprecatedRoundOf(regions: List[Region], inProgress: Set[int], threshold: int, free: int): Set[int] = {
    val most = mostMovable(regions, inProgress)
    val fewest = regions[mostSuitable(regions, sortedRegions(regions))].shards.length()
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
    regions.indices().map(i => elements(regions[i].shards)).flatten()

  // fraktor-added: starts with three regions that have no shards.
  action init: bool = all { state' = initial, lastAction' = Init }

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
    state' = { ...state, answer: Chosen(mostSuitable(state.regions, [0, 1, 2])) },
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
    nondet status = Set(Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed,
      PreparingForShutdown, ReadyForShutdown).oneOf()
    nondet version = Set(1, 2).oneOf()
    nondet sameDataCenter = Set(true, false).oneOf()
    nondet unreachable = Set(true, false).oneOf()
    nondet shard = SHARDS.oneOf()
    nondet absolute = LIMITS.oneOf()
    nondet percent = PERCENTS.oneOf()
    any {
      changeRegion(region, status, version),
      changeOther(status, sameDataCenter, unreachable),
      addShard(region, shard),
      startMoves,
      finishMoves,
      allocate,
      rebalance(absolute, percent),
      rebalanceDeprecated(1, absolute),
      rebalanceDeprecated(2, absolute),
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
          state.regions.indices().forall(i => i > chosen implies not(better(state.regions[i], home))),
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

  // fraktor-added: everything that a coordinator can rely on.
  val invariant: bool = and {
    aNewShardAvoidsTheWorseRegion,
    noRoundAtABadTime,
    noRoundIsLongerThanItsLimit,
    oneRoundAtATime,
    onlyShardsWithAHomeMove,
    noRegionFallsTwoBelowTheOptimum,
    aDeprecatedRoundTakesTheSmallestOfOneRegion,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:124-137
  run leastShardsTest = init
    .then(addShard(0, 1)).then(addShard(1, 2))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)
    .then(addShard(1, 3))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(2)) and invariant)
    .then(startMoves)
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(finishMoves).expect(state.regions[1].shards == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:168-176
  run secondPhaseTest = init
    .then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(1, 3)).then(addShard(1, 4))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(1)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:209-226
  run limitsTest = init
    .then(addShard(1, 1)).then(addShard(1, 2)).then(addShard(1, 3)).then(addShard(1, 4))
    .then(addShard(1, 5)).then(addShard(1, 6))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set(1, 2, 3, 4)) and invariant)
    .then(rebalance(2, 100)).expect(state.answer == Moved(Set(1, 2)) and invariant)
    .then(rebalance(9, 50)).expect(state.answer == Moved(Set(1, 2, 3)) and invariant)
    .then(rebalance(0, 0)).expect(state.answer == Moved(Set(1)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:233-271
  run suitabilityTest = init
    .then(changeRegion(0, Leaving, 1)).then(changeRegion(1, Up, 1)).then(changeRegion(2, Up, 2)).then(addShard(2, 1))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)
    .then(changeRegion(2, Down, 2)).then(allocate).expect(state.answer == Chosen(1) and invariant)
    .then(changeRegion(1, Exiting, 1)).then(allocate).expect(state.answer == Chosen(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:50-54
  run inconsistentOrderTest = init
    .then(changeRegion(0, Joining, 1)).then(changeRegion(2, Up, 2))
    .then(allocate).expect(state.answer == Chosen(0) and invariant)
    .then(changeRegion(0, Up, 1)).then(changeRegion(1, Joining, 1))
    .then(allocate).expect(state.answer == Chosen(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:272-324
  run badTimesTest = init
    .then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(0, 3))
    .then(changeRegion(1, Up, 2)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeRegion(1, Joining, 1)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeRegion(1, Up, 1)).then(changeOther(Up, true, true))
    .then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeOther(WeaklyUp, true, false)).then(rebalance(9, 100)).expect(state.answer == Moved(Set()) and invariant)
    .then(changeOther(Joining, false, true)).then(rebalance(9, 100)).expect(state.answer == Moved(Set(1, 2)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:65-94
  run deprecatedThresholdTest = init
    .then(addShard(0, 3)).then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)
    .then(addShard(0, 1)).then(addShard(0, 2))
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set(1)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set(2)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(1, 9)).expect(state.answer == Moved(Set()) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:165-177
  run deprecatedLimitTest = init
    .then(addShard(1, 1)).then(addShard(1, 2)).then(addShard(1, 3)).then(addShard(1, 4)).then(addShard(1, 5))
    .then(rebalanceDeprecated(2, 9)).expect(state.answer == Moved(Set(1, 2)) and invariant)
    .then(rebalanceDeprecated(2, 1)).expect(state.answer == Moved(Set(1)) and invariant)
    .then(startMoves)
    .then(rebalanceDeprecated(2, 1)).expect(state.answer == Moved(Set()) and invariant)
    .then(rebalanceDeprecated(2, 2)).expect(state.answer == Moved(Set(2)) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantAllocateToOldVersionTest = init.then(changeRegion(1, Up, 2)).then(mutantAllocateToOldVersion)
    .expect(not(aNewShardAvoidsTheWorseRegion))

  // fraktor-added: this negative control breaks the contract.
  run mutantAllocateToLeavingTest = init.then(changeRegion(0, Leaving, 1)).then(mutantAllocateToLeaving)
    .expect(not(aNewShardAvoidsTheWorseRegion))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceDuringUpdateTest = init.then(addShard(0, 1)).then(addShard(0, 2)).then(changeRegion(1, Up, 2))
    .then(mutantRebalanceDuringUpdate(9, 100)).expect(not(noRoundAtABadTime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceAgainstUnreachableTest = init.then(addShard(0, 1)).then(addShard(0, 2))
    .then(changeOther(Up, true, true)).then(mutantRebalanceAgainstUnreachable(9, 100)).expect(not(noRoundAtABadTime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceTwiceTest = init.then(addShard(0, 1)).then(addShard(0, 2)).then(rebalance(9, 100))
    .then(startMoves).then(mutantRebalanceTwice(9, 100)).expect(not(oneRoundAtATime))

  // fraktor-added: this negative control breaks the contract.
  run mutantRebalanceWithoutLimitTest = init.then(addShard(0, 1)).then(addShard(0, 2)).then(addShard(0, 3))
    .then(mutantRebalanceWithoutLimit(1, 100)).expect(not(noRoundIsLongerThanItsLimit))

  // fraktor-added: this negative control breaks the contract.
  run mutantDeprecatedAtThresholdTest = init.then(addShard(0, 1)).then(addShard(0, 2))
    .then(mutantDeprecatedAtThreshold(2, 9)).expect(not(aDeprecatedRoundTakesTheSmallestOfOneRegion))
}
