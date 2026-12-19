// spec-kind: impl
// Pekko v2.0.0: ManagedActorClassification in event/EventBus.scala,
// event/ActorClassificationUnsubscriber.scala, and UnhandledMessageForwarder in event/Logging.scala.
// The actor bus and stream have separate systems. Only the stream's system is dropped.
module event_bus_cleanup {
  type Action = Init | RegisterSubscriber | DropActorBus
    | StartForwarder | PublishUnhandled | DropStreamSystem
    | BugDropActorBusLeaksRegistration | BugStartForwarderHoldsStrongRef
  type ActorBus = { owned: bool, registered: bool }
  type Stream = { owned: bool, forwarderStarted: bool, strongRefs: int }
  type Observation = { actorRegistrationAlive: bool, streamSubscriberAlive: bool, debugDeliveries: int }

  var actorBus: ActorBus
  var stream: Stream
  var observed: Observation
  var lastAction: Action

  // The standalone stream owns one strong reference. Its forwarder holds a weak one.
  pure val forwarderStrongRefs = 0

  action update(bus: ActorBus, eventStream: Stream, debugDeliveries: int, label: Action): bool = all {
    actorBus' = bus,
    stream' = eventStream,
    observed' = {
      actorRegistrationAlive: bus.registered,
      streamSubscriberAlive: eventStream.strongRefs > 0,
      debugDeliveries: debugDeliveries,
    },
    lastAction' = label,
  }

  action init = update({ owned: true, registered: false },
    { owned: true, forwarderStarted: false, strongRefs: 1 }, 0, Init)

  action registerSubscriber = all {
    actorBus.owned,
    not(actorBus.registered),
    update({ ...actorBus, registered: true }, stream, 0, RegisterSubscriber),
  }

  action dropActorBus = all {
    actorBus.owned,
    update({ owned: false, registered: false }, stream, 0, DropActorBus),
  }

  // Negative control (GAP-ES-012): dropping the actor bus without releasing its registration.
  action bugDropActorBusLeaksRegistration = all {
    actorBus.owned,
    update({ ...actorBus, owned: false }, stream, 0, BugDropActorBusLeaksRegistration),
  }

  action startForwarder = all {
    stream.owned,
    not(stream.forwarderStarted),
    update(actorBus, { ...stream, forwarderStarted: true, strongRefs: stream.strongRefs + forwarderStrongRefs },
      0, StartForwarder),
  }

  // Negative control (GAP-ES-012): forwarder holds a strong reference instead of a weak one.
  action bugStartForwarderHoldsStrongRef = all {
    stream.owned,
    not(stream.forwarderStarted),
    update(actorBus, { ...stream, forwarderStarted: true, strongRefs: stream.strongRefs + 1 },
      0, BugStartForwarderHoldsStrongRef),
  }

  action publishUnhandled = all {
    stream.owned,
    update(actorBus, stream, if (stream.forwarderStarted) 1 else 0, PublishUnhandled),
  }

  action dropStreamSystem = all {
    stream.owned,
    update(actorBus, { ...stream, owned: false, strongRefs: stream.strongRefs - 1 }, 0, DropStreamSystem),
  }

  action step = any {
    registerSubscriber,
    dropActorBus,
    startForwarder,
    publishUnhandled,
    dropStreamSystem,
  }

  val droppedBusReleasesRegistration = not(actorBus.owned) implies not(observed.actorRegistrationAlive)
  val droppedStreamReleasesTable = not(stream.owned) implies stream.strongRefs == 0
  val invariant = droppedBusReleasesRegistration and droppedStreamReleasesTable

  val initialized = lastAction == Init
  val registered = lastAction == RegisterSubscriber
  val droppedBus = lastAction == DropActorBus
  val startedForwarder = lastAction == StartForwarder
  val publishedUnhandled = lastAction == PublishUnhandled
  val droppedStream = lastAction == DropStreamSystem

  run droppedActorBusTest = init
    .then(registerSubscriber)
    .expect(observed.actorRegistrationAlive)
    .then(dropActorBus)
    .expect(not(observed.actorRegistrationAlive))

  run forwarderReleasesStreamTest = init
    .then(publishUnhandled)
    .expect(observed.debugDeliveries == 0)
    .then(startForwarder)
    .then(publishUnhandled)
    .expect(observed.debugDeliveries == 1 and observed.streamSubscriberAlive)
    .then(dropStreamSystem)
    .expect(not(observed.streamSubscriberAlive))

  // Negative control (GAP-ES-012): leaking actor registration on bus drop breaks the invariant.
  run bugDropActorBusLeaksRegistrationTest = init
    .then(registerSubscriber)
    .expect(observed.actorRegistrationAlive and invariant)
    .then(bugDropActorBusLeaksRegistration)
    .expect(observed.actorRegistrationAlive and not(droppedBusReleasesRegistration) and not(invariant))

  // Negative control (GAP-ES-012): forwarder holding a strong reference breaks stream table release on drop.
  run bugForwarderStrongRefLeaksStreamTest = init
    .then(bugStartForwarderHoldsStrongRef)
    .then(publishUnhandled)
    .expect(observed.debugDeliveries == 1 and observed.streamSubscriberAlive and invariant)
    .then(dropStreamSystem)
    .expect(observed.streamSubscriberAlive and not(droppedStreamReleasesTable) and not(invariant))
}
