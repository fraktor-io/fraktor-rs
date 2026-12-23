// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Which nodes a remote watcher monitors, and when it gives one up (#444).
//
// A node with watched actors gets heartbeats until its failure detector gives up. The watcher then
// reports the node once and leaves it alone. Only the first watch after all watches of the node were
// removed starts over; neither a quarantine nor a late answer to a heartbeat does anything to it.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala):
// - 227-247         -> `watch`
// - 249-288         -> `unwatch`
// - 305-318         -> `heartbeatTick`
// - 179-193         -> `answer`
// - 320-324         -> `expectFirstAnswer`
// - 195-203         -> `reap`
//
// Not here: a new UID in an answer (`remote_death_watch_replies.qnt`), when the first answer is expected
// (`death_watch_heartbeat.qnt`), and `Terminated` (290-303, `watcher_termination.qnt`).
//
// Deliberate differences from Pekko:
// - `reap` picks the nodes that went silent. Pekko asks the failure detector of each node.
// - The watcher returns the quarantine and the `AddressTerminated` to its caller, who runs them before the
//   next command. In Pekko they are calls inside one message of the actor. Either way nothing comes in
//   between, so they are one step here.
// - `watched` counts pairs of a watcher and its watchee. Pekko holds the pairs in two maps.
// - Pekko ignores watches and unwatches unless a cluster or a setting enables them (221-237, 249-265).
//   Here they always count (docs/pekko-differences/453-remote-watch-setting.yaml).
// - The stop of the actor (146-150) has no action here. The caller drops the watcher.
// - `mutant`, `emitted`, `heartbeats`, `rewatched`, `reported`, `quarantines`, `removedLast`,
//   `firstWatchOf`, and `forgot` exist only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `watch`             -> `RemoteWatcher::watch_remote`
// - `unwatch`           -> `RemoteWatcher::unwatch_remote`
// - `heartbeatTick`     -> `RemoteWatcher::heartbeat_tick`
// - `answer`            -> `RemoteWatcher::receive_heartbeat_rsp`
// - `expectFirstAnswer` -> `RemoteWatcher::trigger_first_heartbeat`
// - `reap`              -> `RemoteWatcher::reap_unreachable`
//
// Model bounds: two nodes with at most two watches each.
module remote_watcher {
  pure val NODES = Set(1, 2)

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var watched: int -> int
  var unreachable: Set[int]
  // Nodes that have a failure detector, and nodes whose UID an answer told.
  var monitored: Set[int]
  var known: Set[int]
  // Reports of each node since it was last reachable.
  var emitted: int -> int
  // What the last action led to.
  var heartbeats: Set[int]
  var rewatched: Set[int]
  var reported: Set[int]
  // The reported nodes that were quarantined by their UID.
  var quarantines: Set[int]
  var removedLast: bool
  // The node that the last action watched for the first time, or 0, and whether it forgot a node.
  var firstWatchOf: int
  var forgot: bool

  action initWith(broken: str): bool = all {
    mutant' = broken,
    watched' = NODES.mapBy(_ => 0),
    unreachable' = Set(),
    monitored' = Set(),
    known' = Set(),
    emitted' = NODES.mapBy(_ => 0),
    heartbeats' = Set(),
    rewatched' = Set(),
    reported' = Set(),
    quarantines' = Set(),
    removedLast' = false,
    firstWatchOf' = 0,
    forgot' = false,
  }

  action init = initWith("none")
  action initNeverForgetsUnreachable = initWith("neverForgetsUnreachable")
  action initForgetsOnLastUnwatch = initWith("forgetsOnLastUnwatch")
  action initForgetsOnAnyWatch = initWith("forgetsOnAnyWatch")
  action initHeartbeatsUnwatched = initWith("heartbeatsUnwatched")
  action initHeartbeatsUnreachable = initWith("heartbeatsUnreachable")
  action initReportsTwice = initWith("reportsTwice")
  action initTakesLateAnswers = initWith("takesLateAnswers")

  type Seen = { beats: Set[int], again: Set[int], gone: Set[int], last: bool }
  pure val nothing: Seen = { beats: Set(), again: Set(), gone: Set(), last: false }

  action observe(seen: Seen): bool = all {
    mutant' = mutant,
    heartbeats' = seen.beats,
    rewatched' = seen.again,
    reported' = seen.gone,
    quarantines' = seen.gone.intersect(known),
    removedLast' = seen.last,
  }

  action setAnswers(detectors: Set[int], uids: Set[int]): bool = all { monitored' = detectors, known' = uids }

  action noteWatch(node: int, forgets: bool): bool = all { firstWatchOf' = node, forgot' = forgets }

  action setNodes(counts: int -> int, givenUpNodes: Set[int], reports: int -> int): bool = all {
    watched' = counts,
    unreachable' = givenUpNodes,
    emitted' = reports,
  }

  action keepNodes = setNodes(watched, unreachable, emitted)
  action keepAnswers = setAnswers(monitored, known)

  action watchNode(node: int): bool = {
    val forgets = or {
      watched.get(node) == 0 and mutant != "neverForgetsUnreachable",
      mutant == "forgetsOnAnyWatch",
    }
    all {
      setNodes(
        watched.setBy(node, count => count + 1),
        if (forgets) unreachable.exclude(Set(node)) else unreachable,
        if (forgets and unreachable.contains(node)) emitted.set(node, 0) else emitted,
      ),
      if (forgets and unreachable.contains(node)) setAnswers(monitored.exclude(Set(node)), known) else keepAnswers,
      observe(nothing),
      noteWatch(if (watched.get(node) == 0) node else 0, forgets and unreachable.contains(node)),
    }
  }

  action unwatchNode(node: int): bool = {
    val last = watched.get(node) == 1
    all {
      if (watched.get(node) == 0) keepNodes
      else setNodes(
        watched.setBy(node, count => count - 1),
        if (last and mutant == "forgetsOnLastUnwatch") unreachable.exclude(Set(node)) else unreachable,
        emitted,
      ),
      if (last) setAnswers(monitored.exclude(Set(node)), known.exclude(Set(node))) else keepAnswers,
      observe({ ...nothing, last: last }),
      noteWatch(0, last and mutant == "forgetsOnLastUnwatch" and unreachable.contains(node)),
    }
  }

  action heartbeatTick = all {
    keepNodes,
    keepAnswers,
    observe({ ...nothing, beats: NODES.filter(node => and {
      watched.get(node) > 0 or mutant == "heartbeatsUnwatched",
      not(unreachable.contains(node)) or mutant == "heartbeatsUnreachable",
    }) }),
    noteWatch(0, false),
  }

  action answerOf(node: int): bool = {
    val taken = watched.get(node) > 0 and (not(unreachable.contains(node)) or mutant == "takesLateAnswers")
    all {
      keepNodes,
      if (taken) setAnswers(monitored.union(Set(node)), known.union(Set(node))) else keepAnswers,
      observe({ ...nothing, again: if (taken) Set(node).exclude(known) else Set() }),
      noteWatch(0, false),
    }
  }

  action expectFirstAnswerOf(node: int): bool = all {
    keepNodes,
    if (watched.get(node) > 0) setAnswers(monitored.union(Set(node)), known) else keepAnswers,
    observe(nothing),
    noteWatch(0, false),
  }

  action reapSilent(silent: Set[int]): bool = {
    val gone = silent.intersect(monitored).filter(node =>
      watched.get(node) > 0 and (not(unreachable.contains(node)) or mutant == "reportsTwice"))
    all {
      setNodes(
        watched,
        unreachable.union(gone),
        NODES.mapBy(node => emitted.get(node) + (if (gone.contains(node)) 1 else 0)),
      ),
      keepAnswers,
      observe({ ...nothing, gone: gone }),
      noteWatch(0, false),
    }
  }

  action watch = {
    nondet watchedNode = NODES.oneOf()
    all { watched.get(watchedNode) < 2, watchNode(watchedNode) }
  }

  action unwatch = {
    nondet unwatchedNode = NODES.oneOf()
    unwatchNode(unwatchedNode)
  }

  action answer = {
    nondet answeringNode = NODES.oneOf()
    answerOf(answeringNode)
  }

  action expectFirstAnswer = {
    nondet expectedNode = NODES.oneOf()
    expectFirstAnswerOf(expectedNode)
  }

  action reap = {
    nondet silentNodes = NODES.powerset().oneOf()
    reapSilent(silentNodes)
  }

  action step = any { watch, unwatch, heartbeatTick, answer, expectFirstAnswer, reap }

  val monitorsOnlyLiveNodes = heartbeats.forall(node =>
    watched.get(node) > 0 and not(unreachable.contains(node)))
  val reportsOnce = NODES.forall(node => emitted.get(node) <= 1)
  // A node was reported exactly if the watcher gave it up and has not started over.
  val givesUpWhatItReported = NODES.forall(node => (emitted.get(node) == 1) iff unreachable.contains(node))
  // The first watch of a node starts over, and nothing else does.
  val onlyFirstWatchForgets = and {
    not(unreachable.contains(firstWatchOf)),
    forgot implies firstWatchOf != 0,
  }
  // Nothing about a node outlives its last watch, except that it is unreachable.
  val keepsNothingOfUnwatched = NODES.forall(node =>
    watched.get(node) == 0 implies not(monitored.union(known).contains(node)))
  val ignoresLateAnswers = rewatched.intersect(unreachable) == Set()
  val invariant = and {
    monitorsOnlyLiveNodes,
    keepsNothingOfUnwatched,
    ignoresLateAnswers,
    reportsOnce,
    givesUpWhatItReported,
    onlyFirstWatchForgets,
  }

  // Node 1 was watched and given up, with its UID known.
  action givenUp(broken: str): bool = initWith(broken)
    .then(watchNode(1)).then(answerOf(1)).then(reapSilent(Set(1)))

  run unwatchedNodeGetsNoHeartbeatTest = init
    .then(heartbeatTick).expect(heartbeats == Set())
    .then(watchNode(1)).then(heartbeatTick).expect(heartbeats == Set(1))
    .then(unwatchNode(1)).expect(removedLast)
    .then(heartbeatTick).expect(heartbeats == Set())

  run nodeIsReportedOnceTest = init
    .then(watchNode(1)).then(reapSilent(NODES)).expect(reported == Set())
    .then(answerOf(1)).expect(rewatched == Set(1))
    .then(reapSilent(NODES)).expect(reported == Set(1) and quarantines == Set(1))
    .then(reapSilent(NODES)).expect(reported == Set())
    .then(heartbeatTick).expect(heartbeats == Set())

  run oneReapReportsEverySilentNodeTest = init
    .then(watchNode(1)).then(watchNode(2)).then(answerOf(1)).then(expectFirstAnswerOf(2))
    .then(reapSilent(NODES)).expect(reported == NODES and quarantines == Set(1))

  run lateAnswerDoesNothingTest = init
    .then(watchNode(1)).then(expectFirstAnswerOf(1)).then(reapSilent(Set(1)))
    .then(answerOf(1)).expect(rewatched == Set() and known == Set() and unreachable == Set(1))

  run firstWatchAfterTheLastUnwatchStartsOverTest = givenUp("none")
    .then(watchNode(1)).expect(unreachable == Set(1))
    .then(unwatchNode(1)).then(unwatchNode(1)).expect(removedLast and unreachable == Set(1))
    .then(watchNode(1)).expect(unreachable == Set() and emitted.get(1) == 0)
    .then(heartbeatTick).expect(heartbeats == Set(1))
    .then(expectFirstAnswerOf(1)).then(reapSilent(Set(1))).expect(reported == Set(1) and quarantines == Set())

  run bugNeverForgetsUnreachableTest = givenUp("neverForgetsUnreachable")
    .then(unwatchNode(1)).then(watchNode(1)).expect(not(onlyFirstWatchForgets))
  run bugForgetsOnLastUnwatchTest =
    givenUp("forgetsOnLastUnwatch").then(unwatchNode(1)).expect(not(onlyFirstWatchForgets))
  run bugForgetsOnAnyWatchTest =
    givenUp("forgetsOnAnyWatch").then(watchNode(1)).expect(not(onlyFirstWatchForgets))
  run bugHeartbeatsUnwatchedTest =
    initHeartbeatsUnwatched.then(heartbeatTick).expect(not(monitorsOnlyLiveNodes))
  run bugHeartbeatsUnreachableTest =
    givenUp("heartbeatsUnreachable").then(heartbeatTick).expect(not(monitorsOnlyLiveNodes))
  run bugReportsTwiceTest = givenUp("reportsTwice").then(reapSilent(Set(1))).expect(not(reportsOnce))
  run bugTakesLateAnswersTest = initTakesLateAnswers
    .then(watchNode(1)).then(expectFirstAnswerOf(1)).then(reapSilent(Set(1)))
    .then(answerOf(1)).expect(not(ignoresLateAnswers))
}
