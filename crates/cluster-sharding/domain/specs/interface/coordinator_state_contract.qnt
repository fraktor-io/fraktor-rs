// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The state of the shard coordinator and the events that change it: which region is the home of a shard,
// which shards wait for a home, and which events do not fit the state.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:479-487, cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:491-561
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/protobuf/ClusterShardingMessageSerializerSpec.scala:52-61, cluster-sharding/src/multi-jvm/scala/org/apache/pekko/cluster/sharding/ClusterShardingSpec.scala:537-560
// Differences: none.
module coordinator_state_contract {
  // fraktor-added: two regions that can register.
  pure val REGIONS = Set(1, 2)

  // fraktor-added: proxies that can register.
  pure val PROXIES = Set(8, 9)

  // fraktor-added: the shards of the model.
  pure val SHARDS = Set(11, 12, 13)

  // fraktor-added: why an event does not fit.
  type Reason = RegionKnown | ProxyKnown | RegionUnknown | ProxyUnknown | ShardAllocated | ShardUnallocated

  // fraktor-added: what the last event led to.
  type Answer = Applied | Refused(Reason)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:499-507
  type State = {
    shards: int -> int,
    regions: int -> List[int],
    regionProxies: Set[int],
    unallocatedShards: Set[int],
    rememberEntities: bool,
    answer: Answer,
  }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | WithRememberEntities({ remember: bool })
    | RegionRegistered({ region: int })
    | ProxyRegistered({ proxy: int })
    | RegionTerminated({ region: int })
    | ProxyTerminated({ proxy: int })
    | HomeAllocated({ shard: int, region: int })
    | HomeDeallocated({ shard: int })
    | Initialized
    | MutantUnknownRegionIsHome({ shard: int, region: int })
    | MutantTwoHomes({ shard: int, region: int })
    | MutantHomeOutlivesItsRegion({ region: int })
    | MutantForgetsRememberedShards({ region: int })
    | MutantWaitsWithoutRemembering({ shard: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:491-493
  pure val initial: State = {
    shards: Map(),
    regions: Map(),
    regionProxies: Set(),
    unallocatedShards: Set(),
    rememberEntities: false,
    answer: Applied,
  }

  // fraktor-added: the elements of a list.
  pure def elements(l: List[int]): Set[int] = l.indices().map(i => l[i])

  // fraktor-added: the state after an event that does not fit: only the answer is new.
  pure def refused(s: State, reason: Reason): State = { ...s, answer: Refused(reason) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:512-517
  pure def withRememberEntitiesOf(s: State, remember: bool): State =
    { ...s, rememberEntities: remember, unallocatedShards: if (remember) s.unallocatedShards else Set(), answer: Applied }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:525-527
  pure def regionRegisteredOn(s: State, region: int): State =
    if (s.regions.keys().contains(region)) refused(s, RegionKnown)
    else { ...s, regions: s.regions.put(region, []), answer: Applied }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:528-530
  pure def proxyRegisteredOn(s: State, proxy: int): State =
    if (s.regionProxies.contains(proxy)) refused(s, ProxyKnown)
    else { ...s, regionProxies: s.regionProxies.union(Set(proxy)), answer: Applied }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:531-535
  pure def regionTerminatedOn(s: State, region: int): State =
    if (not(s.regions.keys().contains(region))) refused(s, RegionUnknown)
    else {
      val lost = elements(s.regions.get(region))
      {
        ...s,
        regions: s.regions.keys().exclude(Set(region)).mapBy(r => s.regions.get(r)),
        shards: s.shards.keys().exclude(lost).mapBy(shard => s.shards.get(shard)),
        unallocatedShards: if (s.rememberEntities) s.unallocatedShards.union(lost) else s.unallocatedShards,
        answer: Applied,
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:536-538
  pure def proxyTerminatedOn(s: State, proxy: int): State =
    if (not(s.regionProxies.contains(proxy))) refused(s, ProxyUnknown)
    else { ...s, regionProxies: s.regionProxies.exclude(Set(proxy)), answer: Applied }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:539-547
  pure def homeAllocatedOn(s: State, shard: int, region: int): State =
    if (not(s.regions.keys().contains(region))) refused(s, RegionUnknown)
    else if (s.shards.keys().contains(shard)) refused(s, ShardAllocated)
    else {
      ...s,
      shards: s.shards.put(shard, region),
      regions: s.regions.put(region, s.regions.get(region).append(shard)),
      unallocatedShards:
        if (s.rememberEntities) s.unallocatedShards.exclude(Set(shard)) else s.unallocatedShards,
      answer: Applied,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:548-557
  pure def homeDeallocatedOn(s: State, shard: int): State =
    if (not(s.shards.keys().contains(shard))) refused(s, ShardUnallocated)
    else {
      val region = s.shards.get(shard)
      {
        ...s,
        shards: s.shards.keys().exclude(Set(shard)).mapBy(other => s.shards.get(other)),
        regions: s.regions.put(region, s.regions.get(region).select(other => other != shard)),
        unallocatedShards: if (s.rememberEntities) s.unallocatedShards.union(Set(shard)) else s.unallocatedShards,
        answer: Applied,
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:491-493
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:512-517
  action withRememberEntities(remember: bool): bool = all {
    state' = withRememberEntitiesOf(state, remember),
    lastAction' = WithRememberEntities({ remember: remember }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:525-527
  action regionRegistered(region: int): bool = all {
    state' = regionRegisteredOn(state, region),
    lastAction' = RegionRegistered({ region: region }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:528-530
  action proxyRegistered(proxy: int): bool = all {
    state' = proxyRegisteredOn(state, proxy),
    lastAction' = ProxyRegistered({ proxy: proxy }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:531-535
  action regionTerminated(region: int): bool = all {
    state' = regionTerminatedOn(state, region),
    lastAction' = RegionTerminated({ region: region }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:536-538
  action proxyTerminated(proxy: int): bool = all {
    state' = proxyTerminatedOn(state, proxy),
    lastAction' = ProxyTerminated({ proxy: proxy }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:539-547
  action homeAllocated(shard: int, region: int): bool = all {
    state' = homeAllocatedOn(state, shard, region),
    lastAction' = HomeAllocated({ shard: shard, region: region }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:548-557
  action homeDeallocated(shard: int): bool = all {
    state' = homeDeallocatedOn(state, shard),
    lastAction' = HomeDeallocated({ shard: shard }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:558-559
  action initialized: bool = all { state' = { ...state, answer: Applied }, lastAction' = Initialized }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet remember = Set(true, false).oneOf()
    nondet region = REGIONS.oneOf()
    nondet proxy = PROXIES.oneOf()
    nondet shard = SHARDS.oneOf()
    any {
      withRememberEntities(remember),
      regionRegistered(region),
      proxyRegistered(proxy),
      regionTerminated(region),
      proxyTerminated(proxy),
      homeAllocated(shard, region),
      homeDeallocated(shard),
      initialized,
    }
  }

  // fraktor-added: negative control, a home that has not registered.
  action mutantUnknownRegionIsHome(shard: int, region: int): bool = all {
    not(state.regions.keys().contains(region)),
    state' = { ...state, shards: state.shards.put(shard, region), answer: Applied },
    lastAction' = MutantUnknownRegionIsHome({ shard: shard, region: region }),
  }

  // fraktor-added: negative control, a shard that a second region gets as well.
  action mutantTwoHomes(shard: int, region: int): bool = all {
    state.shards.keys().contains(shard) and state.regions.keys().contains(region),
    state.shards.get(shard) != region,
    state' = {
      ...state,
      shards: state.shards.put(shard, region),
      regions: state.regions.put(region, state.regions.get(region).append(shard)),
      answer: Applied,
    },
    lastAction' = MutantTwoHomes({ shard: shard, region: region }),
  }

  // fraktor-added: negative control, a terminated region that stays the home of its shards.
  action mutantHomeOutlivesItsRegion(region: int): bool = all {
    state.shards.keys().exists(shard => state.shards.get(shard) == region),
    state' = { ...regionTerminatedOn(state, region), shards: state.shards },
    lastAction' = MutantHomeOutlivesItsRegion({ region: region }),
  }

  // fraktor-added: negative control, remembered shards that nobody starts again.
  action mutantForgetsRememberedShards(region: int): bool = all {
    state.rememberEntities and state.regions.keys().contains(region),
    state.shards.keys().exists(shard => state.shards.get(shard) == region),
    state' = { ...regionTerminatedOn(state, region), unallocatedShards: state.unallocatedShards },
    lastAction' = MutantForgetsRememberedShards({ region: region }),
  }

  // fraktor-added: negative control, a shard that waits for a home although nothing is remembered.
  action mutantWaitsWithoutRemembering(shard: int): bool = all {
    not(state.rememberEntities) and state.shards.keys().contains(shard),
    state' = { ...homeDeallocatedOn(state, shard), unallocatedShards: Set(shard) },
    lastAction' = MutantWaitsWithoutRemembering({ shard: shard }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:540
  val everyHomeIsARegisteredRegion: bool =
    state.shards.keys().forall(shard => state.regions.keys().contains(state.shards.get(shard)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:499-503
  val bothTablesAgree: bool = and {
    state.regions.keys().forall(region => and {
      elements(state.regions.get(region)).forall(shard =>
        state.shards.keys().contains(shard) and state.shards.get(shard) == region),
      elements(state.regions.get(region)).size() == state.regions.get(region).length(),
    }),
    state.shards.keys().forall(shard =>
      state.regions.keys().contains(state.shards.get(shard))
        implies elements(state.regions.get(state.shards.get(shard))).contains(shard)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:505-506
  val onlyRememberedShardsWaitForAHome: bool = and {
    not(state.rememberEntities) implies state.unallocatedShards == Set(),
    state.unallocatedShards.intersect(state.shards.keys()) == Set(),
  }

  // fraktor-added: a region that terminated and has not registered again since.
  val terminated: Set[int] = match lastAction {
    | RegionTerminated(call) => Set(call.region)
    | MutantHomeOutlivesItsRegion(call) => Set(call.region)
    | MutantForgetsRememberedShards(call) => Set(call.region)
    | _ => Set()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:531-535
  val aTerminatedRegionHasNoShards: bool =
    terminated.forall(region => not(state.regions.keys().contains(region)))

  // fraktor-added: everything that a coordinator can rely on.
  val invariant: bool = and {
    everyHomeIsARegisteredRegion,
    bothTablesAgree,
    onlyRememberedShardsWaitForAHome,
    aTerminatedRegionHasNoShards,
  }

  // fraktor-added: every shard that a coordinator has to start somewhere.
  val known: Set[int] = state.shards.keys().union(state.unallocatedShards)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/protobuf/ClusterShardingMessageSerializerSpec.scala:52-61
  run homesTest = init
    .then(regionRegistered(1)).then(regionRegistered(2)).then(proxyRegistered(8))
    .then(homeAllocated(11, 1)).then(homeAllocated(12, 2)).then(homeAllocated(13, 2))
    .expect(and {
      state.shards == Map(11 -> 1, 12 -> 2, 13 -> 2),
      state.regions == Map(1 -> [11], 2 -> [12, 13]),
      state.regionProxies == Set(8),
      invariant,
    })
    .then(initialized).expect(state.answer == Applied and known == SHARDS and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/multi-jvm/scala/org/apache/pekko/cluster/sharding/ClusterShardingSpec.scala:537-560
  run failoverTest = init
    .then(withRememberEntities(true)).then(regionRegistered(1)).then(regionRegistered(2))
    .then(homeAllocated(11, 1)).then(homeAllocated(12, 2)).then(homeAllocated(13, 1))
    .then(regionTerminated(1)).expect(state.unallocatedShards == Set(11, 13) and known == SHARDS and invariant)
    .then(homeAllocated(13, 2)).expect(state.unallocatedShards == Set(11) and known == SHARDS and invariant)
    .then(withRememberEntities(false)).expect(state.unallocatedShards == Set() and invariant)
    .then(regionTerminated(2)).expect(known == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:548-557
  run deallocationTest = init
    .then(regionRegistered(1)).then(homeAllocated(11, 1)).then(homeAllocated(12, 1))
    .then(homeDeallocated(11)).expect(state.regions.get(1) == [12] and state.unallocatedShards == Set() and invariant)
    .then(withRememberEntities(true))
    .then(homeDeallocated(12)).expect(state.regions.get(1) == [] and state.unallocatedShards == Set(12) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/scala/org/apache/pekko/cluster/sharding/ShardCoordinator.scala:524-560
  run refusedEventsTest = init
    .then(homeAllocated(11, 1)).expect(state.answer == Refused(RegionUnknown) and invariant)
    .then(regionTerminated(1)).expect(state.answer == Refused(RegionUnknown) and invariant)
    .then(proxyTerminated(8)).expect(state.answer == Refused(ProxyUnknown) and invariant)
    .then(homeDeallocated(11)).expect(state.answer == Refused(ShardUnallocated) and state == refused(initial, ShardUnallocated))
    .then(regionRegistered(1)).then(regionRegistered(1)).expect(state.answer == Refused(RegionKnown) and invariant)
    .then(proxyRegistered(8)).then(proxyRegistered(8)).expect(state.answer == Refused(ProxyKnown) and invariant)
    .then(homeAllocated(11, 1)).then(homeAllocated(11, 1)).expect(state.answer == Refused(ShardAllocated) and invariant)
    .then(homeAllocated(11, 2)).expect(state.answer == Refused(RegionUnknown) and invariant)
    .then(proxyTerminated(8)).expect(state.answer == Applied and state.regionProxies == Set() and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantUnknownRegionIsHomeTest = init.then(mutantUnknownRegionIsHome(11, 1))
    .expect(not(everyHomeIsARegisteredRegion))

  // fraktor-added: this negative control breaks the contract.
  run mutantTwoHomesTest = init.then(regionRegistered(1)).then(regionRegistered(2)).then(homeAllocated(11, 1))
    .then(mutantTwoHomes(11, 2)).expect(not(bothTablesAgree))

  // fraktor-added: this negative control breaks the contract.
  run mutantHomeOutlivesItsRegionTest = init.then(regionRegistered(1)).then(homeAllocated(11, 1))
    .then(mutantHomeOutlivesItsRegion(1)).expect(not(everyHomeIsARegisteredRegion))

  // fraktor-added: this negative control loses a shard that is remembered.
  run mutantForgetsRememberedShardsTest = init.then(withRememberEntities(true)).then(regionRegistered(1))
    .then(homeAllocated(11, 1)).then(mutantForgetsRememberedShards(1)).expect(known == Set())

  // fraktor-added: this negative control breaks the contract.
  run mutantWaitsWithoutRememberingTest = init.then(regionRegistered(1)).then(homeAllocated(11, 1))
    .then(mutantWaitsWithoutRemembering(11)).expect(not(onlyRememberedShardsWaitForAHome))
}
