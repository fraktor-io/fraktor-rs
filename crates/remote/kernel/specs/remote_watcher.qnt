// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Which nodes a remote watcher monitors, and when it gives one up (#444).
//
// A node with watched actors gets heartbeats until its failure detector gives up. The watcher then
// reports the node once and leaves it alone. Only the first watch after all watches of the node were
// removed starts over; neither a quarantine nor a late heartbeat does anything to it.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala):
// - 227-247         -> `watch`
// - 249-288         -> `unwatch`
// - 305-318         -> `heartbeatTick`
// - 195-202         -> `reap`
// - 146-150         -> `stop`
//
// Deliberate differences from Pekko:
// - `publishing` spans the publication of `AddressTerminated`. The watcher returns the event to its
//   caller, who publishes it, and watches and unwatches wait until then (`deferred`). In Pekko the
//   publication is a call inside one message of the actor, so nothing can happen in between.
//   `finishPublication` is the end of that call, and the caller sends the waiting commands again.
// - `reap` looks at one node. Pekko goes through all of them on each tick.
// - `watched` counts pairs of a watcher and its watchee. Pekko holds the pairs in two maps.
// - Pekko ignores watches and unwatches unless a cluster or a setting enables them (221-237, 249-265).
//   Here they always count (docs/pekko-differences/453-remote-watch-setting.yaml).
// - A stopped watcher refuses commands (`rejectStopped`). A stopped actor gets none.
// - `mutant`, `emitted`, `heartbeats`, `decision`, `quarantines`, `removedLast`, `firstWatchOf`,
//   and `forgot` exist only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `watch`             -> `RemoteWatcher::watch_remote`
// - `unwatch`           -> `RemoteWatcher::unwatch_remote`
// - `heartbeatTick`     -> `RemoteWatcher::heartbeat_tick`
// - `reap`              -> `RemoteWatcher::reap_node_unreachable`
// - `finishPublication` -> `RemoteWatcher::finish_address_terminated_publication`
// - `stop`              -> `RemoteWatcher::stop`
//
// Model bounds: two nodes with at most two watches each, and two deferred commands.
module remote_watcher {
  pure val NODES = Set(1, 2)

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var watched: int -> int
  var unreachable: Set[int]
  // Reports of each node since it was last reachable.
  var emitted: int -> int
  var stopped: bool
  var publishing: bool
  var deferred: int
  // What the last action led to.
  var heartbeats: Set[int]
  var decision: str
  var quarantines: Set[int]
  var removedLast: bool
  // The node that the last action watched for the first time, or 0, and whether it forgot a node.
  var firstWatchOf: int
  var forgot: bool

  action initWith(broken: str): bool = all {
    mutant' = broken,
    watched' = NODES.mapBy(_ => 0),
    unreachable' = Set(),
    emitted' = NODES.mapBy(_ => 0),
    stopped' = false,
    publishing' = false,
    deferred' = 0,
    heartbeats' = Set(),
    decision' = "none",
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
  action initAppliesDuringPublication = initWith("appliesDuringPublication")
  action initAppliesAfterStop = initWith("appliesAfterStop")

  action observe(what: str, beats: Set[int], reported: Set[int], last: bool): bool = all {
    mutant' = mutant,
    decision' = what,
    heartbeats' = beats,
    quarantines' = reported,
    removedLast' = last,
  }

  action noteWatch(node: int, forgets: bool): bool = all { firstWatchOf' = node, forgot' = forgets }

  action setNodes(counts: int -> int, givenUpNodes: Set[int], reports: int -> int): bool = all {
    watched' = counts,
    unreachable' = givenUpNodes,
    emitted' = reports,
  }

  action keepNodes = setNodes(watched, unreachable, emitted)

  action setPhase(isStopped: bool, isPublishing: bool, waiting: int): bool = all {
    stopped' = isStopped,
    publishing' = isPublishing,
    deferred' = waiting,
  }

  def admission: str =
    if (stopped and mutant != "appliesAfterStop") "rejectStopped"
    else if (publishing and mutant != "appliesDuringPublication") "defer"
    else "apply"

  action command: bool =
    setPhase(stopped, publishing, if (admission == "defer") deferred + 1 else deferred)

  action watchNode(node: int): bool = {
    val applies = admission == "apply"
    val forgets = applies and or {
      watched.get(node) == 0 and mutant != "neverForgetsUnreachable",
      mutant == "forgetsOnAnyWatch",
    }
    all {
      if (not(applies)) keepNodes
      else setNodes(
        watched.setBy(node, count => count + 1),
        if (forgets) unreachable.exclude(Set(node)) else unreachable,
        if (forgets and unreachable.contains(node)) emitted.set(node, 0) else emitted,
      ),
      command,
      observe(admission, Set(), Set(), false),
      noteWatch(if (applies and watched.get(node) == 0) node else 0, forgets and unreachable.contains(node)),
    }
  }

  action unwatchNode(node: int): bool = {
    val applies = admission == "apply" and watched.get(node) > 0
    val last = applies and watched.get(node) == 1
    all {
      if (not(applies)) keepNodes
      else setNodes(
        watched.setBy(node, count => count - 1),
        if (last and mutant == "forgetsOnLastUnwatch") unreachable.exclude(Set(node)) else unreachable,
        emitted,
      ),
      command,
      observe(admission, Set(), Set(), last),
      noteWatch(0, last and mutant == "forgetsOnLastUnwatch" and unreachable.contains(node)),
    }
  }

  action heartbeatTick = all {
    keepNodes,
    setPhase(stopped, publishing, deferred),
    observe("none", if (stopped or publishing) Set() else NODES.filter(node => and {
      watched.get(node) > 0 or mutant == "heartbeatsUnwatched",
      not(unreachable.contains(node)) or mutant == "heartbeatsUnreachable",
    }), Set(), false),
    noteWatch(0, false),
  }

  action reapNode(node: int, hasUid: bool): bool = {
    val reports = watched.get(node) > 0 and (not(unreachable.contains(node)) or mutant == "reportsTwice")
    all {
      not(stopped),
      not(publishing),
      if (reports) setNodes(watched, unreachable.union(Set(node)), emitted.setBy(node, count => count + 1))
      else keepNodes,
      setPhase(stopped, reports, deferred),
      observe(
        if (watched.get(node) == 0) "unwatched" else if (reports) "report" else "alreadyUnreachable",
        Set(),
        if (reports and hasUid) Set(node) else Set(),
        false,
      ),
      noteWatch(0, false),
    }
  }

  action finishPublication = all {
    publishing,
    keepNodes,
    setPhase(stopped, false, 0),
    observe("none", Set(), Set(), false),
    noteWatch(0, false),
  }

  action stop = all {
    not(stopped),
    keepNodes,
    setPhase(true, false, 0),
    observe("none", Set(), Set(), false),
    noteWatch(0, false),
  }

  action watch = {
    nondet watchedNode = NODES.oneOf()
    all { watched.get(watchedNode) < 2, deferred < 2, watchNode(watchedNode) }
  }

  action unwatch = {
    nondet unwatchedNode = NODES.oneOf()
    all { deferred < 2, unwatchNode(unwatchedNode) }
  }

  action reap = {
    nondet reapedNode = NODES.oneOf()
    nondet knownUid = Set(false, true).oneOf()
    reapNode(reapedNode, knownUid)
  }

  action step = any { watch, unwatch, heartbeatTick, reap, finishPublication, stop }

  val monitorsOnlyLiveNodes = heartbeats.forall(node =>
    watched.get(node) > 0 and not(unreachable.contains(node)) and not(stopped) and not(publishing))
  val reportsOnce = NODES.forall(node => emitted.get(node) <= 1)
  // A node was reported exactly if the watcher gave it up and has not started over.
  val givesUpWhatItReported = NODES.forall(node => (emitted.get(node) == 1) iff unreachable.contains(node))
  // The first watch of a node starts over, and nothing else does.
  val onlyFirstWatchForgets = and {
    not(unreachable.contains(firstWatchOf)),
    forgot implies firstWatchOf != 0,
  }
  val publicationSerialized = publishing implies decision != "apply"
  val stoppedRejectsCommands = stopped implies not(Set("apply", "defer").contains(decision))
  val invariant = and {
    monitorsOnlyLiveNodes,
    reportsOnce,
    givesUpWhatItReported,
    onlyFirstWatchForgets,
    publicationSerialized,
    stoppedRejectsCommands,
  }

  // Node 1 was watched and given up, with its UID known.
  action givenUp(broken: str): bool = initWith(broken)
    .then(watchNode(1)).then(reapNode(1, true)).then(finishPublication)

  run unwatchedNodeGetsNoHeartbeatTest = init
    .then(heartbeatTick).expect(heartbeats == Set())
    .then(watchNode(1)).then(heartbeatTick).expect(heartbeats == Set(1))
    .then(unwatchNode(1)).expect(removedLast)
    .then(heartbeatTick).expect(heartbeats == Set())

  run nodeIsReportedOnceTest = init
    .then(reapNode(1, true)).expect(decision == "unwatched")
    .then(watchNode(1)).then(reapNode(1, true))
    .expect(decision == "report" and quarantines == Set(1) and publishing)
    .then(finishPublication).then(reapNode(1, true)).expect(decision == "alreadyUnreachable" and quarantines == Set())
    .then(heartbeatTick).expect(heartbeats == Set())

  run firstWatchAfterTheLastUnwatchStartsOverTest = givenUp("none")
    .then(watchNode(1)).expect(unreachable == Set(1))
    .then(unwatchNode(1)).then(unwatchNode(1)).expect(removedLast and unreachable == Set(1))
    .then(watchNode(1)).expect(unreachable == Set() and emitted.get(1) == 0)
    .then(heartbeatTick).expect(heartbeats == Set(1))
    .then(reapNode(1, false)).expect(decision == "report" and quarantines == Set())

  run commandsWaitForThePublicationTest = init
    .then(watchNode(1)).then(reapNode(1, false))
    .then(watchNode(2)).expect(decision == "defer" and watched.get(2) == 0 and deferred == 1)
    .then(unwatchNode(1)).expect(decision == "defer" and watched.get(1) == 1 and deferred == 2)
    .then(finishPublication).expect(deferred == 0)
    .then(watchNode(2)).expect(decision == "apply" and watched.get(2) == 1)
    .then(stop).then(watchNode(1)).expect(decision == "rejectStopped")
    .then(heartbeatTick).expect(heartbeats == Set())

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
  run bugReportsTwiceTest = givenUp("reportsTwice").then(reapNode(1, true)).expect(not(reportsOnce))
  run bugAppliesDuringPublicationTest = initAppliesDuringPublication
    .then(watchNode(1)).then(reapNode(1, false)).then(watchNode(2)).expect(not(publicationSerialized))
  run bugAppliesAfterStopTest =
    initAppliesAfterStop.then(stop).then(watchNode(1)).expect(not(stoppedRejectsCommands))
}
