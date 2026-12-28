// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which region takes a new shard, when the coordinator may move shards, and which shards one round moves,
// with the current strategy and with the deprecated one.
//
// `quint verify` proves the invariant by induction: one call in any state that has it leads to a state that has
// it. So no number of calls limits the proof. Runs and replays walk from `start`, which `init` includes.
//
// A definition names a computed value with a `val` before it uses it more than once. Apalache writes an argument out
// at every use, and the nested ones did not end in 120 s. The shards of an answer are picked out of `SHARDS`, so they
// stay six constants.
//
// CAUTION (2026-12-28, #3399): the comparison of the regions is not transitive when their statuses differ
// (ClusterShardAllocationMixin.scala:50-54,60). With one version and the shards in brackets, Leaving(4) == Exiting(0)
// and Exiting(0) == Leaving(3), but Leaving(3) < Leaving(4). Pekko then takes the order that the sort of the JVM library
// gives (LeastShardAllocationStrategy.scala:109, ShardCoordinator.scala:343), which no permitted source defines. fraktor
// and `orderOf` take the order of a stable insertion sort, so a round may move shards of another region than Pekko does.
// Regions that have a consistent order are sorted as in Pekko.
// Recorded in docs/pekko-differences/3399-region-order-of-mixed-statuses.yaml.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:41-62, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:77-97, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:57-132, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:335-363, actor/src/main/scala/org/apache/pekko/util/Version.scala:153-159
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:123-325, cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/DeprecatedLeastShardAllocationStrategySpec.scala:58-271
// Differences: see docs/pekko-differences/3399-region-order-of-mixed-statuses.yaml.
module shard_allocation_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/LeastShardAllocationStrategySpec.scala:81-87
  pure val REGIONS = 0.to(2)

  // fraktor-added: enough shards for both phases of a round.
  pure val SHARDS = 1.to(6)

  // fraktor-added: the shards one after the other, to count some of them.
  pure val EACH_SHARD = [1, 2, 3, 4, 5, 6]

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

  // fraktor-added: the lowest number of 32 bits. As a version it is 2^31 away from 0. It is not in `VERSIONS`: a run has it,
  // fraktor-added: and `ClusterShardingDomain.Proofs.region_order_half_range` proves the case for all such numbers.
  pure val LOWEST_VERSION = -2147483648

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

  // fraktor-added: what the comparison of two regions reads, and the place of the region in the state.
  type Load = { region: int, status: Status, version: int, count: int }

  // fraktor-added: the three regions as the comparison sees them.
  type Loads = { first: Load, second: Load, third: Load }

  // fraktor-added: the three regions from the best place for a new shard to the worst.
  type Order = { best: Load, middle: Load, worst: Load }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:153-159
  // fraktor-added: `x.compareTo(y) > 0` for one number. The difference wraps at 32 bits, so two numbers that are 2^31 apart are
  // fraktor-added: both not newer than the other one.
  pure def isNewer(x: int, y: int): bool = {
    val distance = x - y
    (distance > 0 and distance < 2147483648) or distance < -2147483648
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:46-62
  // fraktor-added: `compare(y, x) > 0`, the one question that a search asks: it leaves `y` only for a region that is better.
  pure def better(x: Load, y: Load): bool =
    if (x.status != y.status) (not(leaves(x.status)) and leaves(y.status))
    else if (x.version != y.version) isNewer(x.version, y.version)
    else x.count < y.count

  // fraktor-added: the comparison counts the shards and does not look at them.
  pure def loadOf(regions: List[Region], region: int): Load = {
    val it = regions[region]
    { region: region, status: it.status, version: it.version, count: it.shards.length() }
  }

  // fraktor-added: every region is read once.
  pure def loadsOf(regions: List[Region]): Loads =
    { first: loadOf(regions, 0), second: loadOf(regions, 1), third: loadOf(regions, 2) }

  // fraktor-added: the smaller number.
  pure def lower(x: int, y: int): int = {
    val left = x
    val right = y
    if (left < right) left else right
  }

  // fraktor-added: how many shards the set has.
  pure def sizeOf(shards: Set[int]): int = {
    val counted = shards
    EACH_SHARD.foldl(0, (count, shard) => if (counted.contains(shard)) count + 1 else count)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/AbstractLeastShardAllocationStrategy.scala:80-84
  pure def mostSuitable(x: Load, y: Load, z: Load): Load = {
    val best = if (better(y, x)) y else x
    if (better(z, best)) z else best
  }

  // fraktor-added: `sorted` of LeastShardAllocationStrategy.scala:109 for regions that have a consistent order. For the others
  // fraktor-added: its documentation promises nothing, and the model takes the result of an insertion from the left:
  // fraktor-added: every region goes behind the last one that is not worse.
  pure def orderOf(loads: Loads): Order = {
    val isSwapped = better(loads.second, loads.first)
    val ahead = if (isSwapped) loads.second else loads.first
    val behind = if (isSwapped) loads.first else loads.second
    if (not(better(loads.third, behind))) { best: ahead, middle: behind, worst: loads.third }
    else if (not(better(loads.third, ahead))) { best: ahead, middle: loads.third, worst: behind }
    else { best: loads.third, middle: ahead, worst: behind }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:83-84
  pure def oneVersion(loads: Loads): bool =
    loads.second.version == loads.first.version and loads.third.version == loads.first.version

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:88-93
  pure def nobodyInTheWay(loads: Loads, other: Other): bool = and {
    not(other.sameDataCenter and (other.unreachable or joins(other.status))),
    not(joins(loads.first.status)),
    not(joins(loads.second.status)),
    not(joins(loads.third.status)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:115
  pure def countShards(loads: Loads): int = loads.first.count + loads.second.count + loads.third.count

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:118-120
  pure def optimalOf(loads: Loads): int = {
    val count = countShards(loads)
    count / 3 + (if (count % 3 == 0) 0 else 1)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:63-64
  pure def limitOf(loads: Loads, absolute: int, percent: int): int = {
    val count = countShards(loads)
    val relative = if (percent == 100) count else if (percent == 50) count / 2 else if (percent == 25) count / 4 else 0
    val limit = lower(relative, absolute)
    if (limit < 1) 1 else limit
  }

  // fraktor-added: the first `count` shards of a region.
  pure def firstOf(shards: List[int], count: int): Set[int] = {
    val own = shards
    val end = count
    PLACES.filter(place => place < end).map(place => own[place])
  }

  // fraktor-added: the shards of a region.
  pure def elements(shards: List[int]): Set[int] = {
    val own = shards
    val placed = firstOf(own, own.length())
    SHARDS.filter(shard => placed.contains(shard))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:88-89
  pure def missing(count: int, optimal: int): int = if (count < optimal - 1) optimal - 1 - count else 0

  // fraktor-added: one round, `selected.take(limit)`. The sorted regions put their first shards into `selected` one after
  // fraktor-added: the other. The first phase (LeastShardAllocationStrategy.scala:66-79) takes what a region has above the
  // fraktor-added: optimal number. Without such a region the second one (`:81-103`) takes one shard of every region that has
  // fraktor-added: the optimal number, and as many as others miss. A limit is at least one, so the first phase moves nothing
  // fraktor-added: only without such a region.
  pure def roundOf(regions: List[Region], loads: Loads, limit: int): Set[int] = {
    val order = orderOf(loads)
    val optimal = optimalOf(loads)
    val hasExcess = loads.first.count > optimal or loads.second.count > optimal or loads.third.count > optimal
    val missed = missing(loads.first.count, optimal) + missing(loads.second.count, optimal)
      + missing(loads.third.count, optimal)
    val most = if (hasExcess) limit else lower(missed, limit)
    pure def offered(load: Load): int =
      if (hasExcess) (if (load.count > optimal) load.count - optimal else 0)
      else if (load.count > 0 and load.count >= optimal) 1
      else 0
    val ofBest = lower(offered(order.best), most)
    val ofMiddle = lower(offered(order.middle), most - ofBest)
    val ofWorst = lower(offered(order.worst), most - ofBest - ofMiddle)
    pure def share(region: int): int =
      if (order.best.region == region) ofBest else if (order.middle.region == region) ofMiddle else ofWorst
    val taken = firstOf(regions[0].shards, share(0)).union(firstOf(regions[1].shards, share(1)))
      .union(firstOf(regions[2].shards, share(2)))
    SHARDS.filter(shard => taken.contains(shard))
  }

  // fraktor-added: the shards of a region that are not moving yet.
  pure def movableOf(shards: List[int], inProgress: Set[int]): Set[int] = {
    val held = elements(shards)
    held.filter(shard => not(inProgress.contains(shard)))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:347-351
  pure def mostMovable(regions: List[Region], order: Order, inProgress: Set[int]): Set[int] = {
    val first = movableOf(regions[0].shards, inProgress)
    val second = movableOf(regions[1].shards, inProgress)
    val third = movableOf(regions[2].shards, inProgress)
    val firstSize = sizeOf(first)
    val secondSize = sizeOf(second)
    val thirdSize = sizeOf(third)
    pure def sizeIn(region: int): int = if (region == 0) firstSize else if (region == 1) secondSize else thirdSize
    val inBest = sizeIn(order.best.region)
    val inMiddle = sizeIn(order.middle.region)
    val inWorst = sizeIn(order.worst.region)
    val most =
      if (inBest >= inMiddle and inBest >= inWorst) order.best.region
      else if (inMiddle >= inWorst) order.middle.region
      else order.worst.region
    SHARDS.filter(shard =>
      if (most == 0) first.contains(shard) else if (most == 1) second.contains(shard) else third.contains(shard))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:345-358
  pure def deprecatedRoundOf(regions: List[Region], loads: Loads, inProgress: Set[int], threshold: int, free: int): Set[int] = {
    val order = orderOf(loads)
    val most = mostMovable(regions, order, inProgress)
    val fewest = mostSuitable(order.best, order.middle, order.worst).count
    val above = sizeOf(most) - fewest - threshold
    val count = lower(lower(above, threshold), free)
    most.filter(shard => sizeOf(most.filter(other => other < shard)) < count)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:352-357
  pure def areSmallestAbove(shards: Set[int], movable: Set[int], fewest: int, threshold: int): bool = and {
    shards.subseteq(movable),
    movable.forall(kept => shards.contains(kept) or shards.forall(shard => shard < kept)),
    sizeOf(movable) - fewest > threshold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:352-357
  pure def leavesTheThreshold(s: State, shards: Set[int], threshold: int): bool = {
    val loads = loadsOf(s.regions)
    val fewest = lower(lower(loads.first.count, loads.second.count), loads.third.count)
    val first = movableOf(s.regions[0].shards, s.inProgress)
    val second = movableOf(s.regions[1].shards, s.inProgress)
    val third = movableOf(s.regions[2].shards, s.inProgress)
    or {
      shards == Set(),
      areSmallestAbove(shards, first, fewest, threshold),
      areSmallestAbove(shards, second, fewest, threshold),
      areSmallestAbove(shards, third, fewest, threshold),
    }
  }

  // fraktor-added: a region that gives shards keeps no less than the optimal number without one.
  pure def keepsEnough(shards: List[int], round: Set[int], total: int): bool = {
    val own = shards
    val held = elements(own)
    val kept = sizeOf(held.filter(shard => not(round.contains(shard))))
    kept < own.length() implies 3 * (kept + 1) >= total
  }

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
  pure def allShards(regions: List[Region]): Set[int] = {
    val first = elements(regions[0].shards)
    val second = elements(regions[1].shards)
    val third = elements(regions[2].shards)
    SHARDS.filter(shard => first.contains(shard) or second.contains(shard) or third.contains(shard))
  }

  // fraktor-added: what every call needs from the regions, and leaves behind: every shard is in one place. A region that has
  // fraktor-added: as many different shards as places names none twice, and none that is not in `SHARDS`.
  pure def hasOneHomePerShard(regions: List[Region]): bool = {
    val first = elements(regions[0].shards)
    val second = elements(regions[1].shards)
    val third = elements(regions[2].shards)
    and {
      regions.length() == 3,
      sizeOf(first) == regions[0].shards.length(),
      sizeOf(second) == regions[1].shards.length(),
      sizeOf(third) == regions[2].shards.length(),
      SHARDS.forall(shard => not(or {
        first.contains(shard) and second.contains(shard),
        first.contains(shard) and third.contains(shard),
        second.contains(shard) and third.contains(shard),
      })),
    }
  }

  // fraktor-added: starts with three regions that have no shards.
  action start: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: any state that keeps the invariant, reachable or not: all shards in any order, cut into the shards of
  // fraktor-added: the three regions and the shards without a region, and any shards that are moving. The answer is the last
  // fraktor-added: round, because `startMoves` reads it. No other call reads the answer, and no call reads the last action.
  // fraktor-added: `start` is one of these states. The regions always keep the rule in front of the state, and the solver
  // fraktor-added: knows it from there.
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
    nondet hasMoved = Set(true, false).oneOf()
    val shards = [first, second, third, fourth, fifth, sixth]
    val regions = [
      { status: statusOne, version: versionOne, shards: shards.slice(0, cutOne) },
      { status: statusTwo, version: versionTwo, shards: shards.slice(cutOne, cutTwo) },
      { status: statusThree, version: versionThree, shards: shards.slice(cutTwo, cutThree) },
    ]
    val other = { status: otherStatus, sameDataCenter: sameDataCenter, unreachable: unreachable }
    val loads = loadsOf(regions)
    val homes = allShards(regions)
    val canMove = and {
      hasMoved,
      last.forall(shard => homes.contains(shard) and not(inProgress.contains(shard))),
      oneVersion(loads),
      nobodyInTheWay(loads, other),
    }
    all {
      hasOneHomePerShard(regions),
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
  action init: bool = anywhere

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
  action startMoves: bool = {
    val round = moved
    all {
      state' = {
        ...state,
        inProgress: SHARDS.filter(shard => state.inProgress.contains(shard) or round.contains(shard)),
        answer: Nothing,
      },
      lastAction' = StartMoves,
    }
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
  action allocate: bool = {
    val loads = loadsOf(state.regions)
    all {
      state' = { ...state, answer: Chosen(mostSuitable(loads.first, loads.second, loads.third).region) },
      lastAction' = Allocate,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:105-130
  action rebalance(absolute: int, percent: int): bool = {
    val loads = loadsOf(state.regions)
    val limit = limitOf(loads, absolute, percent)
    val round = roundOf(state.regions, loads, limit)
    val isGoodTime = and {
      state.inProgress == Set(),
      oneVersion(loads),
      nobodyInTheWay(loads, state.other),
      countShards(loads) > 0,
    }
    all {
      state' = { ...state, answer: Moved(round.filter(shard => isGoodTime)) },
      lastAction' = Rebalance({ absolute: absolute, percent: percent }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:339-362
  action rebalanceDeprecated(threshold: int, maxSimultaneous: int): bool = {
    val loads = loadsOf(state.regions)
    val free = maxSimultaneous - sizeOf(state.inProgress)
    val round = deprecatedRoundOf(state.regions, loads, state.inProgress, threshold, free)
    val isGoodTime = free > 0 and oneVersion(loads) and nobodyInTheWay(loads, state.other)
    all {
      state' = { ...state, answer: Moved(round.filter(shard => isGoodTime)) },
      lastAction' = RebalanceDeprecated({ threshold: threshold, maxSimultaneous: maxSimultaneous }),
    }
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
    not(oneVersion(loadsOf(state.regions))),
    state' = { ...state, answer: Moved(roundOf(state.regions, loadsOf(state.regions), limitOf(loadsOf(state.regions), absolute, percent))) },
    lastAction' = MutantRebalanceDuringUpdate({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a round that an unreachable member cannot confirm.
  action mutantRebalanceAgainstUnreachable(absolute: int, percent: int): bool = all {
    state.other.sameDataCenter and state.other.unreachable,
    state' = { ...state, answer: Moved(roundOf(state.regions, loadsOf(state.regions), limitOf(loadsOf(state.regions), absolute, percent))) },
    lastAction' = MutantRebalanceAgainstUnreachable({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a second round before the first one has ended.
  action mutantRebalanceTwice(absolute: int, percent: int): bool = all {
    state.inProgress != Set(),
    state' = { ...state, answer: Moved(roundOf(state.regions, loadsOf(state.regions), limitOf(loadsOf(state.regions), absolute, percent))) },
    lastAction' = MutantRebalanceTwice({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a round that moves more than its limit.
  action mutantRebalanceWithoutLimit(absolute: int, percent: int): bool = all {
    limitOf(loadsOf(state.regions), absolute, percent) < roundOf(state.regions, loadsOf(state.regions), 9).size(),
    state' = { ...state, answer: Moved(roundOf(state.regions, loadsOf(state.regions), 9)) },
    lastAction' = MutantRebalanceWithoutLimit({ absolute: absolute, percent: percent }),
  }

  // fraktor-added: negative control, a deprecated round that starts at the threshold and not above it.
  action mutantDeprecatedAtThreshold(threshold: int, maxSimultaneous: int): bool = {
    val loads = loadsOf(state.regions)
    val round = deprecatedRoundOf(state.regions, loads, state.inProgress, threshold, maxSimultaneous)
    val most = mostMovable(state.regions, orderOf(loads), state.inProgress)
    all {
      state.inProgress.size() < maxSimultaneous,
      state' = {
        ...state,
        answer: Moved(most.filter(shard => round.contains(shard) or most.forall(other => shard <= other))),
      },
      lastAction' = MutantDeprecatedAtThreshold({ threshold: threshold, maxSimultaneous: maxSimultaneous }),
    }
  }

  // fraktor-added: the shards of the last round.
  val moved: Set[int] = SHARDS.filter(shard => match state.answer {
    | Moved(shards) => shards.contains(shard)
    | _ => false
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:46-62
  val aNewShardAvoidsTheWorseRegion: bool = match state.answer {
    | Chosen(chosen) => {
        val loads = loadsOf(state.regions)
        val home = if (chosen == 0) loads.first else if (chosen == 1) loads.second else loads.third
        and {
          REGIONS.contains(chosen),
          chosen < 1 implies not(better(loads.second, home)),
          chosen < 2 implies not(better(loads.third, home)),
          leaves(home.status) implies
            (leaves(loads.first.status) and leaves(loads.second.status) and leaves(loads.third.status)),
          (loads.first.status == loads.second.status and loads.first.status == loads.third.status) implies and {
            loads.first.version <= home.version,
            loads.second.version <= home.version,
            loads.third.version <= home.version,
          },
        }
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:77-97
  val noRoundAtABadTime: bool = {
    val loads = loadsOf(state.regions)
    moved != Set() implies and {
      loads.first.version == loads.second.version and loads.first.version == loads.third.version,
      not(joins(loads.first.status) or joins(loads.second.status) or joins(loads.third.status)),
      state.other.sameDataCenter implies (not(state.other.unreachable) and not(joins(state.other.status))),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:63-64
  val noRoundIsLongerThanItsLimit: bool = {
    val loads = loadsOf(state.regions)
    val taken = sizeOf(moved)
    match lastAction {
      | Rebalance(call) => taken <= limitOf(loads, call.absolute, call.percent)
      | MutantRebalanceWithoutLimit(call) => taken <= limitOf(loads, call.absolute, call.percent)
      | RebalanceDeprecated(call) => and {
          taken <= call.threshold,
          taken > 0 implies sizeOf(state.inProgress) + taken <= call.maxSimultaneous,
        }
      | _ => true
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:105-107
  val oneRoundAtATime: bool = match lastAction {
    | Rebalance(call) => state.inProgress != Set() implies moved == Set()
    | MutantRebalanceTwice(call) => state.inProgress != Set() implies moved == Set()
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:347-350
  val onlyShardsWithAHomeMove: bool = {
    val round = moved
    val homes = allShards(state.regions)
    round.forall(shard => homes.contains(shard) and not(state.inProgress.contains(shard)))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/LeastShardAllocationStrategy.scala:83-87
  val noRegionFallsTwoBelowTheOptimum: bool = match lastAction {
    | Rebalance(call) => {
        val round = moved
        val total = countShards(loadsOf(state.regions))
        and {
          keepsEnough(state.regions[0].shards, round, total),
          keepsEnough(state.regions[1].shards, round, total),
          keepsEnough(state.regions[2].shards, round, total),
        }
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:352-357
  val aDeprecatedRoundTakesTheSmallestOfOneRegion: bool = {
    val round = moved
    match lastAction {
      | RebalanceDeprecated(call) => leavesTheThreshold(state, round, call.threshold)
      | MutantDeprecatedAtThreshold(call) => leavesTheThreshold(state, round, call.threshold)
      | _ => true
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:539-547
  val everyShardHasOneHome: bool = and {
    hasOneHomePerShard(state.regions),
    state.inProgress.subseteq(SHARDS),
    match state.answer {
      | Moved(shards) => shards.subseteq(SHARDS)
      | _ => true
    },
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
  run leastShardsTest = start.expect(invariant)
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/internal/ClusterShardAllocationMixin.scala:52-54
  run wrappingVersionTest = start
    .then(changeRegion(2, Leaving, 1)).then(changeRegion(0, Up, 0)).then(changeRegion(1, Up, LOWEST_VERSION))
    .then(allocate).expect(state.answer == Chosen(0))
    .then(changeRegion(0, Up, LOWEST_VERSION)).then(changeRegion(1, Up, 0))
    .then(allocate).expect(state.answer == Chosen(0))
    .then(changeRegion(0, Up, 1)).then(changeRegion(1, Up, LOWEST_VERSION))
    .then(allocate).expect(state.answer == Chosen(1))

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
