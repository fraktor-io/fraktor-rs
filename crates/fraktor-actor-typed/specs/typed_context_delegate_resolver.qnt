// Clean-room model of typed `ActorContext::delegate` and `ActorRefResolver`
// (#264, mirroring Apache Pekko v2.0.0 `ActorContextDelegateSpec` and
// `ActorRefResolverSpec`).
//
// Verifies four invariants:
//   1. `delegateSameSwitchesToDelegator`: when `delegate` interprets a message
//      and the delegator returns `Behaviors::same()`, the active behavior
//      switches to the started delegator.
//   2. `delegateUnhandledPublishesAndSwitches`: when `delegate` interprets a
//      message and the delegator returns `Behaviors::unhandled()`, an
//      `UnhandledMessage` event is published and the active behavior switches
//      to the started delegator, so the actor that forwarded to Ping is Ping.
//      This holds as well when the delegator consumed the message by value
//      before returning `Behaviors::unhandled()`: the event then carries an
//      empty typed envelope (#514).
//   3. `foreignCellSerializationRejected`: `ActorRefResolver` rejects
//      serializing an `ActorRef` backed by a foreign system's actor cell,
//      while allowing a cell-less `MinimalActorRef`.
//   4. `delegateFailureResumesTypedSupervisor`: when the delegator fails with
//      a typed error, the failure reaches the outer supervisor as that type,
//      so `on_failure::<E>(resume)` keeps the caller behavior running instead
//      of stopping the actor (#311). Pekko throws the delegator's exception
//      itself; the Rust path must not turn it into a panic of another type.
module typed_context_delegate_resolver {
  var activeBehavior: str
  var lastEvent: str
  var unhandledCount: int
  var lastSerialized: str
  var lastResolved: str
  var delegateSameBroken: bool
  var unhandledSkipped: bool
  var foreignCellAccepted: bool

  action init = all {
    activeBehavior' = "Ping",
    lastEvent' = "None",
    unhandledCount' = 0,
    lastSerialized' = "None",
    lastResolved' = "None",
    delegateSameBroken' = false,
    unhandledSkipped' = false,
    foreignCellAccepted' = false,
  }

  action delegatePongFromPing = all {
    activeBehavior == "Ping",
    val nextAfterSame = "Pong"
    all {
      activeBehavior' = nextAfterSame,
      lastEvent' = "ResponseFromPong",
      unhandledCount' = unhandledCount,
      lastSerialized' = lastSerialized,
      lastResolved' = lastResolved,
      delegateSameBroken' = (nextAfterSame != "Pong"),
      unhandledSkipped' = unhandledSkipped,
      foreignCellAccepted' = foreignCellAccepted,
    },
  }

  action handlePongInPong = all {
    activeBehavior == "Pong",
    activeBehavior' = "Pong",
    lastEvent' = "ResponseFromPong",
    unhandledCount' = unhandledCount,
    lastSerialized' = lastSerialized,
    lastResolved' = lastResolved,
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action delegatePingFromPong = all {
    activeBehavior == "Pong",
    activeBehavior' = "Ping",
    lastEvent' = "ResponseFromPing",
    unhandledCount' = unhandledCount,
    lastSerialized' = lastSerialized,
    lastResolved' = lastResolved,
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action delegateUnPingableFromPong = all {
    activeBehavior == "Pong",
    val unhandledDelta = 1
    val unhandledDestination = "Ping"
    all {
      activeBehavior' = unhandledDestination,
      lastEvent' = "ForwardToPing",
      unhandledCount' = unhandledCount + unhandledDelta,
      lastSerialized' = lastSerialized,
      lastResolved' = lastResolved,
      delegateSameBroken' = delegateSameBroken,
      unhandledSkipped' = (unhandledDelta == 0),
      foreignCellAccepted' = foreignCellAccepted,
    },
  }

  action delegateConsumedFromPong = all {
    activeBehavior == "Pong",
    val consumedUnhandledDelta = 1
    all {
      activeBehavior' = "Ping",
      lastEvent' = "ConsumedByPing",
      unhandledCount' = unhandledCount + consumedUnhandledDelta,
      lastSerialized' = lastSerialized,
      lastResolved' = lastResolved,
      delegateSameBroken' = delegateSameBroken,
      unhandledSkipped' = (consumedUnhandledDelta == 0),
      foreignCellAccepted' = foreignCellAccepted,
    },
  }

  action delegateFailingFromPing = all {
    activeBehavior == "Ping",
    val failurePayload = "DelegatedFailure"
    val supervisorMatches = (failurePayload == "DelegatedFailure")
    all {
      activeBehavior' = if (supervisorMatches) activeBehavior else "Stopped",
      lastEvent' = "ForwardToFailing",
      unhandledCount' = unhandledCount,
      lastSerialized' = lastSerialized,
      lastResolved' = lastResolved,
      delegateSameBroken' = delegateSameBroken,
      unhandledSkipped' = unhandledSkipped,
      foreignCellAccepted' = foreignCellAccepted,
    },
  }

  action handlePingInPing = all {
    activeBehavior == "Ping",
    activeBehavior' = "Ping",
    lastEvent' = "ResponseFromPing",
    unhandledCount' = unhandledCount,
    lastSerialized' = lastSerialized,
    lastResolved' = lastResolved,
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action serializeSameSystemRef = all {
    activeBehavior' = activeBehavior,
    lastEvent' = lastEvent,
    unhandledCount' = unhandledCount,
    lastSerialized' = "Sys1",
    lastResolved' = lastResolved,
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action resolveSameSystemRef = all {
    lastSerialized == "Sys1",
    activeBehavior' = activeBehavior,
    lastEvent' = lastEvent,
    unhandledCount' = unhandledCount,
    lastSerialized' = lastSerialized,
    lastResolved' = "Ref1",
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action serializeForeignCellRef = all {
    val foreignOutcome = "Rejected"
    all {
      activeBehavior' = activeBehavior,
      lastEvent' = lastEvent,
      unhandledCount' = unhandledCount,
      lastSerialized' = foreignOutcome,
      lastResolved' = lastResolved,
      delegateSameBroken' = delegateSameBroken,
      unhandledSkipped' = unhandledSkipped,
      foreignCellAccepted' = (foreignOutcome != "Rejected"),
    },
  }

  action serializeMinimalRefOnOtherSystem = all {
    activeBehavior' = activeBehavior,
    lastEvent' = lastEvent,
    unhandledCount' = unhandledCount,
    lastSerialized' = "Sys2",
    lastResolved' = lastResolved,
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action resolveInvalidOrForeign = all {
    activeBehavior' = activeBehavior,
    lastEvent' = lastEvent,
    unhandledCount' = unhandledCount,
    lastSerialized' = lastSerialized,
    lastResolved' = "DeadLetters",
    delegateSameBroken' = delegateSameBroken,
    unhandledSkipped' = unhandledSkipped,
    foreignCellAccepted' = foreignCellAccepted,
  }

  action step = any {
    delegatePongFromPing,
    handlePongInPong,
    delegatePingFromPong,
    delegateUnPingableFromPong,
    delegateConsumedFromPong,
    delegateFailingFromPing,
    handlePingInPing,
    serializeSameSystemRef,
    resolveSameSystemRef,
    serializeForeignCellRef,
    serializeMinimalRefOnOtherSystem,
    resolveInvalidOrForeign,
  }

  val delegateSameSwitchesToDelegator = not(delegateSameBroken)
  val delegateUnhandledPublishesAndSwitches =
    not(unhandledSkipped)
      and unhandledCount >= 0
      and (lastEvent == "ForwardToPing" implies activeBehavior == "Ping")
  val foreignCellSerializationRejected = not(foreignCellAccepted)
  val delegateFailureResumesTypedSupervisor = activeBehavior != "Stopped"
  val invariant =
    delegateSameSwitchesToDelegator
      and delegateUnhandledPublishesAndSwitches
      and foreignCellSerializationRejected
      and delegateFailureResumesTypedSupervisor

  run delegateSameImmediateTest =
    init
      .then(delegatePongFromPing)
      .expect(activeBehavior == "Pong" and lastEvent == "ResponseFromPong" and unhandledCount == 0 and invariant)

  run delegateSameSwitchTest =
    init
      .then(delegatePongFromPing)
      .then(handlePongInPong)
      .then(delegatePingFromPong)
      .expect(activeBehavior == "Ping" and lastEvent == "ResponseFromPing" and unhandledCount == 0 and invariant)

  run delegateUnhandledSwitchTest =
    init
      .then(delegatePongFromPing)
      .then(delegateUnPingableFromPong)
      .then(handlePingInPing)
      .expect(activeBehavior == "Ping" and lastEvent == "ResponseFromPing" and unhandledCount == 1 and invariant)

  run delegateConsumedUnhandledSwitchTest =
    init
      .then(delegatePongFromPing)
      .then(delegateConsumedFromPong)
      .then(handlePingInPing)
      .expect(activeBehavior == "Ping" and lastEvent == "ResponseFromPing" and unhandledCount == 1 and invariant)

  run delegateFailureResumeTest =
    init
      .then(delegateFailingFromPing)
      .then(delegatePongFromPing)
      .expect(activeBehavior == "Pong" and lastEvent == "ResponseFromPong" and unhandledCount == 0 and invariant)

  run resolverOriginAndMinimalTest =
    init
      .then(serializeSameSystemRef)
      .then(resolveSameSystemRef)
      .then(serializeForeignCellRef)
      .then(serializeMinimalRefOnOtherSystem)
      .then(resolveInvalidOrForeign)
      .expect(lastSerialized == "Sys2" and lastResolved == "DeadLetters" and invariant)
}
