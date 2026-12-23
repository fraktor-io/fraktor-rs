// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How the watches of local actors share the watch of a remote actor (#444).
//
// Two local actors may watch A, and the first of them may also watch B on another node. The remote
// system hears about the first watch and the end of the last one. When the node of A is given up,
// every watcher of A is told and its watches are gone; the next watch starts over.
//
// Pekko v2.0.0 sources (remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala):
// - 227-247 -> `change` (watch)
// - 249-288 -> `change` (unwatch)
// - 195-208 -> `reap`
// - 290-303 -> `reap` (the watches are gone after `Terminated`)
//
// Deliberate differences from Pekko:
// - `reap` is one step. In Pekko `AddressTerminated` goes through the event bus, and the watcher gets
//   its own `Terminated` messages afterwards.
// - `lost` exists only to observe the walk. Pekko has no such state.
//
// Actions and the production code they replay on:
// - `change` -> `RemoteDeathWatch::watch`, `RemoteDeathWatch::unwatch`
// - `reap`   -> `RemoteDeathWatch::reap_unreachable`, with the failure detector of A unavailable
//
// Commands during a publication belong to remote_watcher.qnt: `reap_unreachable` ends the
// publication before it returns.
module remote_subscriptions {
  // Watches: "a1" is the first actor on A, "a2" the second one on A, and "b1" the first one on B.
  pure val WATCHES = Set("a1", "a2", "b1")
  pure val ON_A = Set("a1", "a2")

  var watches: Set[str]
  var watchedA: int
  var watchedB: int
  // Whether the node of A was given up.
  var unreachable: bool
  // What the last action sent to the remote system.
  var sent: str
  // The watchers of A that the last action told, and the watches it ended.
  var terminated: Set[str]
  var lost: Set[str]

  pure def onNodeOf(watch: str, active: Set[str]): int = active.filter(w => (w == "b1") == (watch == "b1")).size()

  action setWatches(now: Set[str], givenUp: bool, message: str, told: Set[str], ended: Set[str]): bool = all {
    watches' = now,
    watchedA' = onNodeOf("a1", now),
    watchedB' = onNodeOf("b1", now),
    unreachable' = givenUp,
    sent' = message,
    terminated' = told,
    lost' = ended,
  }

  action init = setWatches(Set(), false, "none", Set(), Set())

  action changeWith(watch: str, add: bool, everyTime: bool, forgets: bool): bool = {
    val now = if (add) watches.union(Set(watch)) else watches.exclude(Set(watch))
    val before = onNodeOf(watch, watches)
    val after = onNodeOf(watch, now)
    val message =
      if (after > before and (before == 0 or everyTime)) (if (watch == "b1") "watchB" else "watchA")
      else if (after < before and (after == 0 or everyTime)) (if (watch == "b1") "unwatchB" else "unwatchA")
      else "none"
    val startsOver = forgets and add and watch != "b1" and before == 0
    setWatches(now, unreachable and not(startsOver), message, Set(), Set())
  }

  action change(watch: str, add: bool): bool = changeWith(watch, add, false, true)

  action reapWith(tells: Set[str]): bool = {
    val ended = watches.intersect(ON_A)
    setWatches(watches.exclude(ON_A), unreachable or ended != Set(), "none", ended.intersect(tells), ended)
  }

  action reap = reapWith(ON_A)

  action step = {
    nondet watch = WATCHES.oneOf()
    nondet add = Set(false, true).oneOf()
    any { change(watch, add), reap }
  }

  // The remote system hears about the first watch of an actor and the end of the last one.
  val onlyFirstAndLastAreSent = and {
    sent == "watchA" implies watchedA == 1,
    sent == "unwatchA" implies watchedA == 0,
    sent == "watchB" implies watchedB == 1,
    sent == "unwatchB" implies watchedB == 0,
  }
  val everyWatcherIsTold = terminated == lost
  val watchedNodeIsMonitored = unreachable implies watchedA == 0
  val invariant = and { onlyFirstAndLastAreSent, everyWatcherIsTold, watchedNodeIsMonitored }

  // Each broken action keeps its name, so that the replay sees which one it took.
  action sendsEveryWatch = {
    nondet extraWatch = ON_A.oneOf()
    changeWith(extraWatch, true, true, true)
  }
  action sendsEveryUnwatch = {
    nondet extraUnwatch = ON_A.oneOf()
    changeWith(extraUnwatch, false, true, true)
  }
  action staysUnreachable = {
    nondet lateWatch = ON_A.oneOf()
    changeWith(lateWatch, true, false, false)
  }
  action tellsOneWatcher = reapWith(Set("a1"))

  action mutantSendsEveryWatchStep = any { step, sendsEveryWatch }
  action mutantSendsEveryUnwatchStep = any { step, sendsEveryUnwatch }
  action mutantStaysUnreachableStep = any { step, staysUnreachable }
  action mutantTellsOneWatcherStep = any { step, tellsOneWatcher }

  action bothWatchA = init.then(change("a1", true)).then(change("a2", true))

  run watchersShareOneWatchTest = init
    .then(change("a1", true)).expect(sent == "watchA")
    .then(change("a1", true)).expect(sent == "none" and watchedA == 1)
    .then(change("a2", true)).expect(sent == "none" and watchedA == 2)
    .then(change("b1", true)).expect(sent == "watchB")
    .then(change("a1", false)).expect(sent == "none")
    .then(change("a1", false)).expect(sent == "none" and watchedA == 1)
    .then(change("a2", false)).expect(sent == "unwatchA")
    .then(change("b1", false)).expect(sent == "unwatchB")

  run everyWatcherOfALostNodeIsToldTest = bothWatchA
    .then(change("b1", true))
    .then(reap).expect(terminated == ON_A and unreachable and watchedA == 0 and watchedB == 1)
    .then(reap).expect(terminated == Set() and unreachable)
    .then(change("a2", false)).expect(sent == "none" and unreachable)
    .then(change("a2", true)).expect(sent == "watchA" and not(unreachable))
    .then(reap).expect(terminated == Set("a2"))

  run bugSendsEveryWatchTest = init.then(change("a1", true)).then(changeWith("a2", true, true, true))
    .expect(not(onlyFirstAndLastAreSent))
  run bugSendsEveryUnwatchTest = bothWatchA.then(changeWith("a1", false, true, true))
    .expect(not(onlyFirstAndLastAreSent))
  run bugStaysUnreachableTest = bothWatchA.then(reap).then(changeWith("a1", true, false, false))
    .expect(not(watchedNodeIsMonitored))
  run bugTellsOneWatcherTest = bothWatchA.then(tellsOneWatcher).expect(not(everyWatcherIsTold))
}
