// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: ActorRef.scala:501-526 (IgnoreActorRef extends MinimalActorRef),
// ActorRefProvider.scala:426 (ignoreRef), ActorSystemAdapter.scala:93-94
// (cachedIgnoreRef / ignoreRef), and ActorRefIgnoreSpec.scala:31-156.
//
// IgnoreActorRef is a singleton MinimalActorRef at fraktor://local/ignore (uid 0)
// that silently drops all incoming messages without forwarding to dead letters,
// ignores Watch and Unwatch system messages without emitting Terminated or
// failing the watcher, causes asks that route replies to it to time out, and
// preserves its singleton identity across toClassic / toTyped round-trips.
module typed_actor_ref_ignore {
  var singletonCount: int
  var counter: int
  var probeReceived: int
  var deadLetters: int
  var askTimedOut: bool
  var watcherWatching: bool
  var watcherAlive: bool
  var watcherTerminatedSignals: int
  var watcherForwarded: int
  var roundTripped: bool

  action init = all {
    singletonCount' = 0,
    counter' = 0,
    probeReceived' = 0,
    deadLetters' = 0,
    askTimedOut' = false,
    watcherWatching' = false,
    watcherAlive' = true,
    watcherTerminatedSignals' = 0,
    watcherForwarded' = 0,
    roundTripped' = false,
  }

  action acquireSameType = all {
    singletonCount' = if (singletonCount == 0) 1 else singletonCount,
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action acquireOtherTypeAs(fresh: bool): bool = all {
    singletonCount' = if (fresh) singletonCount + 1 else (if (singletonCount == 0) 1 else singletonCount),
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action acquireOtherType = acquireOtherTypeAs(false)

  action roundTripClassic = all {
    singletonCount' = if (singletonCount == 0) 1 else singletonCount,
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = true,
  }

  action tellToProbe = all {
    counter < 4,
    singletonCount' = singletonCount,
    counter' = counter + 1,
    probeReceived' = probeReceived + 1,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action tellToIgnoreAs(toDeadLetters: bool): bool = all {
    counter < 4,
    singletonCount' = if (singletonCount == 0) 1 else singletonCount,
    counter' = counter + 1,
    probeReceived' = probeReceived,
    deadLetters' = if (toDeadLetters) deadLetters + 1 else deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action tellToIgnore = tellToIgnoreAs(false)

  action askWithIgnoreReply = all {
    counter < 4,
    not(askTimedOut),
    singletonCount' = if (singletonCount == 0) 1 else singletonCount,
    counter' = counter + 1,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = true,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action watchIgnoreAs(emitTerminated: bool): bool = all {
    watcherAlive,
    not(watcherWatching),
    singletonCount' = if (singletonCount == 0) 1 else singletonCount,
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = true,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = if (emitTerminated) watcherTerminatedSignals + 1 else watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action watchIgnore = watchIgnoreAs(false)

  action unwatchIgnore = all {
    watcherAlive,
    watcherWatching,
    singletonCount' = singletonCount,
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = false,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded,
    roundTripped' = roundTripped,
  }

  action forwardWhileWatching = all {
    watcherAlive,
    watcherForwarded < 3,
    singletonCount' = singletonCount,
    counter' = counter,
    probeReceived' = probeReceived,
    deadLetters' = deadLetters,
    askTimedOut' = askTimedOut,
    watcherWatching' = watcherWatching,
    watcherAlive' = watcherAlive,
    watcherTerminatedSignals' = watcherTerminatedSignals,
    watcherForwarded' = watcherForwarded + 1,
    roundTripped' = roundTripped,
  }

  action step = any {
    acquireSameType,
    acquireOtherType,
    roundTripClassic,
    tellToProbe,
    tellToIgnore,
    askWithIgnoreReply,
    watchIgnore,
    unwatchIgnore,
    forwardWhileWatching,
  }

  val invariant = all {
    singletonCount <= 1,
    deadLetters == 0,
    watcherAlive,
    watcherTerminatedSignals == 0,
    probeReceived <= counter,
    roundTripped implies singletonCount == 1,
  }

  run ignoreMessagesTest = init
    .then(tellToProbe)
    .then(tellToIgnore)
    .then(tellToProbe)
    .expect(counter == 3 and probeReceived == 2 and deadLetters == 0)

  run askTimeoutTest = init
    .then(askWithIgnoreReply)
    .expect(counter == 1 and askTimedOut and deadLetters == 0)

  run watchAndForwardTest = init
    .then(watchIgnore)
    .then(forwardWhileWatching)
    .then(unwatchIgnore)
    .then(forwardWhileWatching)
    .expect(watcherAlive and not(watcherWatching) and watcherTerminatedSignals == 0 and watcherForwarded == 2)

  run singletonAndRoundTripTest = init
    .then(acquireSameType)
    .then(acquireOtherType)
    .then(roundTripClassic)
    .expect(singletonCount == 1 and roundTripped and deadLetters == 0)
}
