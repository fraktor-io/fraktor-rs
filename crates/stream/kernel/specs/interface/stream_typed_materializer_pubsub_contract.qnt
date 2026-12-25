// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Typed Materializer lifecycle and stream-typed PubSub
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:204-290
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
//   - stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala:29-74
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:145-165
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:33-80
//   - stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:27-72
//
// Includes Rust-specific abnormal transition perspectives (2026-12-10):
//   1) In-flight / deferred Topic.Subscribe registration before first publish (single-source model)
//   2) Unexecuted Drop after enqueue (owning actor stop -> abrupt termination; PubSub cancel / overflow drop / fail)
//   3) Re-entrant callback (stream completion triggering actor stop or PubSub publish loop)
//   4) Panicking shutdown hook: RetainedRegistry::shutdown_all runs each stream's abort hook
//      through the execution host's catch, so one panicking on_error does not keep the other
//      streams from failing abruptly, and discards the panic as tryAbort does
//      (ActorGraphInterpreter.scala:887-912,1063-1080). A no_std
//      host catches nothing (docs/pekko-differences/497-512-no-std-shutdown-hook-panic.yaml)
module stream_typed_materializer_pubsub {
  // Typed Materializer lifecycle
  var systemAlive: bool
  var boundActorAlive: bool
  var boundMatActive: bool
  var boundRunningStreams: int     // 0..2
  var boundStreamsAbruptlyFailed: int
  var boundLifecycleChildAlive: bool  // BoundMaterializerActor, the materializer's lifecycle child
  var shutdownCallbackPanicked: bool  // true once a downstream shutdown callback unwound with a panic
  var shutdownPanicEscaped: bool      // true once such a panic unwound out of Materializer.shutdown

  // PubSub.source & PubSub.sink state (single-source model: assumes no other subscribers on topic)
  var pubSubOverflowStrategy: str  // "dropHead" | "dropBuffer" | "fail"
  var topicAlive: bool
  var pubSubSourceState: str       // "idle" | "subscribing" | "subscribed" | "failed" | "cancelled"
  var pubSubBuffered: int          // 0..2
  var pubSubDelivered: int
  var pubSubDroppedOnCancel: int
  var pubSubDroppedOnOverflow: int // dropHead: +1, dropBuffer: +pubSubBuffered (keeps new), fail: +(pubSubBuffered + 1)
  var pubSubPublished: int
  var pubSubDeadLetters: int

  // Re-entry safety
  var reentrantDoubleAbrupt: bool

  action initWith(strategy: str): bool = all {
    systemAlive' = true,
    boundActorAlive' = true,
    boundMatActive' = true,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = 0,
    pubSubOverflowStrategy' = strategy,
    topicAlive' = true,
    pubSubSourceState' = "idle",
    pubSubBuffered' = 0,
    pubSubDelivered' = 0,
    pubSubDroppedOnCancel' = 0,
    pubSubDroppedOnOverflow' = 0,
    pubSubPublished' = 0,
    pubSubDeadLetters' = 0,
    boundLifecycleChildAlive' = true,
    shutdownCallbackPanicked' = false,
    shutdownPanicEscaped' = false,
    reentrantDoubleAbrupt' = false,
  }

  action init: bool = {
    nondet strategy = Set("dropHead", "dropBuffer", "fail").oneOf()
    initWith(strategy)
  }

  // Materializer.scala:205-206 — materialize stream on actor-context-bound Materializer
  action materializeOnBoundActor: bool = all {
    systemAlive,
    boundActorAlive,
    boundMatActive,
    boundRunningStreams < 2,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams + 1,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Materializer.scala:200, MaterializerForTypedSpec.scala:64-78
  // + Rust abnormal transition (2): owning actor stops -> materializer stops & bound streams fail abruptly
  action boundActorStops: bool = all {
    boundActorAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = false,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Rust abnormal transition (3): a re-entrant or repeated shutdown after the materializer stopped
  // (by its owning actor or by an explicit shutdown) is idempotent
  action reentrantStopIdempotent: bool = all {
    not(boundMatActive),
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = false,
  }

  // Materializer.shutdown on a context-bound materializer while its owning actor keeps running
  // (PhasedFusingActorMaterializer.shutdown sends PoisonPill to its supervisor): active streams
  // fail abruptly and the lifecycle child stops. The PoisonPill in flight (Rust abnormal
  // transition (1)) is folded into this step: the shutdown flag is set before the PoisonPill is
  // sent, so a re-entrant shutdown in that window is `reentrantStopIdempotent`.
  action boundMaterializerShutdown: bool = all {
    boundActorAlive,
    boundMatActive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = false,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Materializer.shutdown when a downstream stream's on_error callback panics during shutdown
  // (#387 / #407 / #409): PoisonPill is enqueued to BoundMaterializerActor before invoking
  // StreamMaterializer::shutdown callbacks, so the lifecycle child still terminates even when
  // the callback unwinds.
  // Rust abnormal transition (4) (#497 / #512): RetainedRegistry::shutdown_all catches each
  // panicking abort hook, aborts every other stream, and discards the panic as Pekko's tryAbort
  // does (ActorGraphInterpreter.scala:906-909), so every running stream fails abruptly and
  // shutdown returns.
  action boundMaterializerShutdownPanickingCallback: bool = all {
    boundActorAlive,
    boundMatActive,
    boundRunningStreams > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = false,
    shutdownCallbackPanicked' = true,
    shutdownPanicEscaped' = false,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSub.scala:46-55 + Rust abnormal transition (1): materialize PubSub.source -> Topic.Subscribe in-flight
  action pubSubSourceMaterialize: bool = all {
    pubSubSourceState == "idle",
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = "subscribing",
    pubSubBuffered' = 0,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:40-43 — Topic processes Topic.Subscribe(ref)
  action pubSubTopicConfirmSubscribe: bool = all {
    pubSubSourceState == "subscribing",
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = "subscribed",
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSub.scala:35-38,58-73 & ActorRefSource.scala:145-165 — PubSub.sink publishes without backpressure.
  // When topic alive & subscribed:
  //   - pubSubBuffered < 2 -> buffer (+1)
  //   - pubSubBuffered >= 2 & dropHead -> drop 1, buffer stays 2
  //   - pubSubBuffered >= 2 & dropBuffer -> drop all existing (2), buffer becomes 1 (new item)
  //   - pubSubBuffered >= 2 & fail -> fail stream ("failed"), drop existing + incoming (3), buffer becomes 0
  // When topic stopped or this source not subscribed (single-source model): counted as dead letters.
  action pubSubSinkPublish: bool = all {
    pubSubPublished < 4,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' =
      if (topicAlive and pubSubSourceState == "subscribed" and pubSubBuffered >= 2 and pubSubOverflowStrategy == "fail")
        "failed"
      else
        pubSubSourceState,
    pubSubBuffered' =
      if (topicAlive and pubSubSourceState == "subscribed") (
        if (pubSubBuffered < 2)
          pubSubBuffered + 1
        else if (pubSubOverflowStrategy == "dropHead")
          pubSubBuffered
        else if (pubSubOverflowStrategy == "dropBuffer")
          1
        else
          0
      ) else pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' =
      if (topicAlive and pubSubSourceState == "subscribed" and pubSubBuffered >= 2) (
        if (pubSubOverflowStrategy == "dropHead")
          pubSubDroppedOnOverflow + 1
        else if (pubSubOverflowStrategy == "dropBuffer")
          pubSubDroppedOnOverflow + pubSubBuffered
        else
          pubSubDroppedOnOverflow + pubSubBuffered + 1
      ) else pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished + 1,
    pubSubDeadLetters' =
      if (topicAlive and pubSubSourceState == "subscribed")
        pubSubDeadLetters
      else
        pubSubDeadLetters + 1,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:46 — downstream requests and receives buffered topic message
  action pubSubSourceDeliver: bool = all {
    pubSubSourceState == "subscribed",
    pubSubBuffered > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered - 1,
    pubSubDelivered' = pubSubDelivered + 1,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSubSpec.scala:47 + Rust abnormal transition (2): cancel drops buffered items & unsubscribes
  action pubSubSourceCancel: bool = all {
    (pubSubSourceState == "subscribing" or pubSubSourceState == "subscribed"),
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = "cancelled",
    pubSubBuffered' = 0,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel + pubSubBuffered,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // PubSub.scala:60-61 — topic actor stops; subsequent publishes go to dead letters even when buffer is full
  action topicActorStops: bool = all {
    topicAlive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = false,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action idle: bool = all {
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action step: bool = any {
    materializeOnBoundActor,
    boundActorStops,
    boundMaterializerShutdown,
    boundMaterializerShutdownPanickingCallback,
    reentrantStopIdempotent,
    pubSubSourceMaterialize,
    pubSubTopicConfirmSubscribe,
    pubSubSinkPublish,
    pubSubSourceDeliver,
    pubSubSourceCancel,
    topicActorStops,
    idle,
  }

  // --- Invariants ---
  val deadBoundActorStopsMaterializerAndStreams =
    not(boundActorAlive) implies (not(boundMatActive) and boundRunningStreams == 0)
  val pubSubBufferWithinBound = pubSubBuffered >= 0 and pubSubBuffered <= 2
  val cancelledPubSubHasEmptyBuffer =
    (pubSubSourceState == "cancelled" or pubSubSourceState == "failed") implies pubSubBuffered == 0
  val pubSubConservation =
    pubSubDelivered + pubSubBuffered + pubSubDroppedOnCancel + pubSubDroppedOnOverflow + pubSubDeadLetters == pubSubPublished
  val noReentrantDoubleAbrupt = not(reentrantDoubleAbrupt)
  val stoppedMaterializerReleasesLifecycleChild = not(boundMatActive) implies not(boundLifecycleChildAlive)
  val stoppedMaterializerHasNoRunningStreams = not(boundMatActive) implies boundRunningStreams == 0
  val shutdownDiscardsHookPanic = not(shutdownPanicEscaped)

  val invariant = and {
    deadBoundActorStopsMaterializerAndStreams,
    stoppedMaterializerReleasesLifecycleChild,
    stoppedMaterializerHasNoRunningStreams,
    shutdownDiscardsHookPanic,
    pubSubBufferWithinBound,
    cancelledPubSubHasEmptyBuffer,
    pubSubConservation,
    noReentrantDoubleAbrupt,
  }

  // --- Negative-control bug actions ---
  action bugKeepBoundStreamsAliveAfterActorStop: bool = all {
    boundActorAlive,
    boundRunningStreams > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = true,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugShutdownKeepsLifecycleChildAlive: bool = all {
    boundActorAlive,
    boundMatActive,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Mutant restoring the pre-#407 ordering where StreamMaterializer::shutdown runs before
  // sending PoisonPill to BoundMaterializerActor, so a panicking on_error callback unwinds
  // before the lifecycle child is stopped.
  action bugShutdownPanicKeepsLifecycleChildAlive: bool = all {
    boundActorAlive,
    boundMatActive,
    boundRunningStreams > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = true,
    shutdownPanicEscaped' = false,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Mutant for the plain hook loop before #497 / #512: the first panicking on_error unwinds
  // RetainedRegistry::shutdown_all and the other streams are never aborted. The model keeps those
  // never-aborted streams counted as running (the registry itself had already dropped them).
  action bugShutdownPanicStopsAtFirstStream: bool = all {
    boundActorAlive,
    boundMatActive,
    boundRunningStreams > 1,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = boundRunningStreams - 1,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + 1,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = false,
    shutdownCallbackPanicked' = true,
    shutdownPanicEscaped' = false,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  // Mutant restoring the rethrow of 59e5d9f2: every stream is aborted, but the first hook panic is
  // raised again to the caller of shutdown instead of being discarded.
  action bugShutdownRethrowsHookPanic: bool = all {
    boundActorAlive,
    boundMatActive,
    boundRunningStreams > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + boundRunningStreams,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = false,
    shutdownCallbackPanicked' = true,
    shutdownPanicEscaped' = true,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugLeakBufferOnPubSubCancel: bool = all {
    pubSubSourceState == "subscribed",
    pubSubBuffered > 0,
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = "cancelled",
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugDropPublishWithoutDeadLetter: bool = all {
    not(topicAlive),
    systemAlive' = systemAlive,
    boundActorAlive' = boundActorAlive,
    boundMatActive' = boundMatActive,
    boundRunningStreams' = boundRunningStreams,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished + 1,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = reentrantDoubleAbrupt,
  }

  action bugReentrantDoubleAbrupt: bool = all {
    not(boundActorAlive),
    systemAlive' = systemAlive,
    boundActorAlive' = false,
    boundMatActive' = false,
    boundRunningStreams' = 0,
    boundStreamsAbruptlyFailed' = boundStreamsAbruptlyFailed + 1,
    pubSubOverflowStrategy' = pubSubOverflowStrategy,
    topicAlive' = topicAlive,
    pubSubSourceState' = pubSubSourceState,
    pubSubBuffered' = pubSubBuffered,
    pubSubDelivered' = pubSubDelivered,
    pubSubDroppedOnCancel' = pubSubDroppedOnCancel,
    pubSubDroppedOnOverflow' = pubSubDroppedOnOverflow,
    pubSubPublished' = pubSubPublished,
    pubSubDeadLetters' = pubSubDeadLetters,
    boundLifecycleChildAlive' = boundLifecycleChildAlive,
    shutdownCallbackPanicked' = shutdownCallbackPanicked,
    shutdownPanicEscaped' = shutdownPanicEscaped,
    reentrantDoubleAbrupt' = true,
  }

  action mutantStep: bool = any { step, bugKeepBoundStreamsAliveAfterActorStop }

  // --- Positive witness runs ---
  run boundMaterializerAbruptTerminationTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(boundActorStops)
      .then(reentrantStopIdempotent)
      .expect(and {
        invariant,
        not(boundMatActive),
        boundRunningStreams == 0,
        boundStreamsAbruptlyFailed == 1,
      })

  run boundMaterializerExplicitShutdownTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(boundMaterializerShutdown)
      .then(reentrantStopIdempotent)
      .then(boundActorStops)
      .expect(and {
        invariant,
        not(boundLifecycleChildAlive),
        boundRunningStreams == 0,
        boundStreamsAbruptlyFailed == 1,
      })

  run boundMaterializerShutdownPanickingCallbackTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(boundMaterializerShutdownPanickingCallback)
      .then(reentrantStopIdempotent)
      .then(boundActorStops)
      .expect(and {
        invariant,
        not(boundLifecycleChildAlive),
        shutdownCallbackPanicked,
        boundRunningStreams == 0,
        boundStreamsAbruptlyFailed == 1,
      })

  run boundMaterializerShutdownPanickingCallbackTwoStreamsTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(materializeOnBoundActor)
      .then(boundMaterializerShutdownPanickingCallback)
      .then(reentrantStopIdempotent)
      .then(boundActorStops)
      .expect(and {
        invariant,
        not(boundLifecycleChildAlive),
        shutdownCallbackPanicked,
        boundRunningStreams == 0,
        boundStreamsAbruptlyFailed == 2,
      })

  run pubSubSourceAndSinkDeliveryTest =
    initWith("dropHead")
      .then(pubSubSourceMaterialize)
      .then(pubSubSinkPublish)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSourceDeliver)
      .then(pubSubSourceCancel)
      .expect(and {
        invariant,
        pubSubDeadLetters == 1,
        pubSubDelivered == 1,
        pubSubSourceState == "cancelled",
      })

  // dropHead: 3 publishes with bufferSize=2 -> 2 buffered, 1 dropped; then topic stop -> dead letter
  run pubSubOverflowAndDeadTopicTest =
    initWith("dropHead")
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(topicActorStops)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubBuffered == 2,
        pubSubDroppedOnOverflow == 1,
        pubSubDeadLetters == 1,
        pubSubPublished == 4,
      })

  // dropBuffer (ActorRefSource.scala:145-152): 3 publishes with bufferSize=2 -> clears 2, buffers 1 new
  run pubSubOverflowDropBufferTest =
    initWith("dropBuffer")
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubBuffered == 1,
        pubSubDroppedOnOverflow == 2,
        pubSubPublished == 3,
      })

  // fail: 3rd publish fails stream, empties buffer, drops 3; 4th publish goes to dead letters
  run pubSubOverflowFailTest =
    initWith("fail")
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubSourceState == "failed",
        pubSubBuffered == 0,
        pubSubDroppedOnOverflow == 3,
        pubSubDeadLetters == 1,
        pubSubPublished == 4,
      })

  run pubSubDeadTopicAndCancelDropTest =
    initWith("dropHead")
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(pubSubSourceCancel)
      .then(topicActorStops)
      .then(pubSubSinkPublish)
      .expect(and {
        invariant,
        pubSubDroppedOnCancel == 1,
        pubSubDeadLetters == 1,
      })

  // --- Negative-control runs ---
  run bugKeepBoundStreamsAliveAfterActorStopTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(bugKeepBoundStreamsAliveAfterActorStop)
      .expect(not(deadBoundActorStopsMaterializerAndStreams) and not(invariant))

  run bugShutdownKeepsLifecycleChildAliveTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(bugShutdownKeepsLifecycleChildAlive)
      .expect(not(stoppedMaterializerReleasesLifecycleChild) and not(invariant))

  run bugShutdownPanicKeepsLifecycleChildAliveTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(bugShutdownPanicKeepsLifecycleChildAlive)
      .expect(and {
        shutdownCallbackPanicked,
        not(stoppedMaterializerReleasesLifecycleChild),
        not(invariant),
      })

  run bugShutdownPanicStopsAtFirstStreamTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(materializeOnBoundActor)
      .then(bugShutdownPanicStopsAtFirstStream)
      .expect(and {
        shutdownCallbackPanicked,
        boundStreamsAbruptlyFailed == 1,
        not(stoppedMaterializerHasNoRunningStreams),
        not(invariant),
      })

  run bugShutdownRethrowsHookPanicTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(materializeOnBoundActor)
      .then(bugShutdownRethrowsHookPanic)
      .expect(and {
        shutdownCallbackPanicked,
        boundStreamsAbruptlyFailed == 2,
        not(shutdownDiscardsHookPanic),
        not(invariant),
      })

  run bugLeakBufferOnPubSubCancelTest =
    initWith("dropHead")
      .then(pubSubSourceMaterialize)
      .then(pubSubTopicConfirmSubscribe)
      .then(pubSubSinkPublish)
      .then(bugLeakBufferOnPubSubCancel)
      .expect(not(cancelledPubSubHasEmptyBuffer) and not(invariant))

  run bugDropPublishWithoutDeadLetterTest =
    initWith("dropHead")
      .then(topicActorStops)
      .then(bugDropPublishWithoutDeadLetter)
      .expect(not(pubSubConservation) and not(invariant))

  run bugReentrantDoubleAbruptTest =
    initWith("dropHead")
      .then(materializeOnBoundActor)
      .then(boundActorStops)
      .then(bugReentrantDoubleAbrupt)
      .expect(not(noReentrantDoubleAbrupt) and not(invariant))
}
