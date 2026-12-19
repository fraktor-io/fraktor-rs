// spec-kind: interface
// The messages a test actor receives by itself, and the queue it leaves to
// dead letters when it stops (#1192), from Pekko v2.0.0 only. A test probe's
// ref is the plain `TestActor` of `TestKit.scala:117-150`, started by
// `systemActorOf` (`:188-198`), so `ActorCell.autoReceiveMessage`
// (`ActorCell.scala:587-599`) handles `Kill`, `PoisonPill`, and `Identify`
// before `TestActor.receive` sees them: none of them enters the queue.
//
// `Identify` to a running target is answered with an `ActorIdentity` naming
// the target; to a stopped one, by dead letters with an `ActorIdentity` naming
// no actor (`EmptyLocalActorRef.specialHandle`). `Kill` throws
// `ActorKilledException`, which the system guardian's default decider stops
// (`FaultHandling.scala:218-220`); `PoisonPill` and `ActorSystem.stop` stop the
// target too. Once it stops, `TestActor.postStop` (`TestKit.scala:144-149`)
// sends each message left in its queue to dead letters, and a watcher that
// watches it holds one Terminated for it. A plain message to a stopped target
// goes to dead letters directly.
//
// The observer sends every message, watches the target, and listens to the
// dead letters addressed to the target.
//
// `Identify` and `Kill` may come from a thread that is not driving the system
// while another thread drives it (#1257). In Pekko they still go to the
// target's mailbox, so the sender never fails, the identity comes back and the
// target stops as with a message sent from the driving thread.
//
// The target may stop while it handles a message, with another message
// waiting behind it in its mailbox (#1257). In Pekko `postStop` runs once
// `receive` has returned, so the message in hand is in the queue and goes to
// dead letters with it, and the message behind it is left in the mailbox of a
// stopped actor, which goes to dead letters too.
//
// Both reach dead letters before the watcher's Terminated (#1213):
// `FaultHandling.finishTerminate` (`dungeon/FaultHandling.scala:247-269`) runs
// `postStop`, then detaches the mailbox, whose clean-up sends what is left to
// dead letters, and only then tells the watchers. `lettersBeforeTerminated` is
// the number of dead letters the observer holds when the Terminated reaches
// it. A `Kill` stops the target through its supervisor, the system guardian,
// whose `logFailure` (`FaultHandling.scala:404-422`) publishes an `Error`
// ("Kill") from the target's path; `killErrors` counts them. No other stop
// logs one.
//
// TestProbeSpec.scala:200-210 watches an already stopped target and receives
// Terminated after the messages already in the observer's queue. The reply
// scenarios (TestProbeSpec.scala:32-56) use the sender of the last received
// message, including the sender that completes an ask future.
module test_actor_auto_receive {
  type Event =
    | WatchTarget | SendMessage | SendIdentify | SetAutoPilot | SendAutoPilotStop
    | SpawnWithStrategy | SpawnWithoutStrategy | SendKill | SendPoisonPill | StopTarget
    | SendIdentifyFromAnotherThread | SendKillFromAnotherThread | StopWithMessageInHand
    | WatchStoppedWithNonEmptyQueue | ReplyToSender | ReplyToAskFuture | Idle

  type Mutation =
    | Correct | QueueIdentify | QueueKill | FailSender | TerminatedFirst | SilentKill
    | KeepQueue | KeepQueueButCount | LoseInHand | LoseInHandButCount
    | SkipLiveIdentity | SkipStoppedThreadIdentity | ContinueAutoPilot | IgnoreStrategy
    | DropLateTerminated | UseStaleReplySender

  pure val mutation: Mutation = Correct

  pure val events = Set(
    WatchTarget, SendMessage, SendIdentify, SetAutoPilot, SendAutoPilotStop,
    SpawnWithStrategy, SpawnWithoutStrategy, SendKill, SendPoisonPill, StopTarget,
    SendIdentifyFromAnotherThread, SendKillFromAnotherThread, StopWithMessageInHand,
    WatchStoppedWithNonEmptyQueue, ReplyToSender, ReplyToAskFuture, Idle,
  )

  type Expected = {
    queued: int,
    liveIdentifies: int,
    stoppedIdentifies: int,
    killReceived: bool,
    autoPilotHandled: int,
    supervisedChildren: int,
    nonEmptyWatchOrdered: int,
    repliedToSender: int,
    repliedToFuture: int,
  }

  var running: bool
  var watched: bool
  var queued: int
  var deadLetters: int
  var terminated: int
  var identified: int
  var unidentified: int
  var sent: int
  var senderFailed: bool
  var lettersBeforeTerminated: int
  var killErrors: int
  var autoPilotActive: bool
  var autoPilotHandled: int
  var spawnedChildren: int
  var supervisedChildren: int
  var nonEmptyWatchOrdered: int
  var repliedToSender: int
  var repliedToFuture: int
  var expected: Expected

  action init = all {
    running' = true,
    watched' = false,
    queued' = 0,
    deadLetters' = 0,
    terminated' = 0,
    identified' = 0,
    unidentified' = 0,
    sent' = 0,
    senderFailed' = false,
    lettersBeforeTerminated' = 0,
    killErrors' = 0,
    autoPilotActive' = false,
    autoPilotHandled' = 0,
    spawnedChildren' = 0,
    supervisedChildren' = 0,
    nonEmptyWatchOrdered' = 0,
    repliedToSender' = 0,
    repliedToFuture' = 0,
    expected' = {
      queued: 0, liveIdentifies: 0, stoppedIdentifies: 0,
      killReceived: false, autoPilotHandled: 0, supervisedChildren: 0,
      nonEmptyWatchOrdered: 0, repliedToSender: 0, repliedToFuture: 0,
    },
  }

  pure def countIf(condition: bool): int = if (condition) 1 else 0

  pure def failsFromAnotherThread(event: Event, fault: Mutation): bool =
    fault == FailSender and (event == SendIdentifyFromAnotherThread or event == SendKillFromAnotherThread)

  def canTake(event: Event, fault: Mutation): bool =
    if (failsFromAnotherThread(event, fault) or (event == SendKill and fault == QueueKill)) sent < 4
    else match event {
      | WatchTarget => running and not(watched)
      | SendMessage => sent < 4
      | SendIdentify => sent < 4
      | SetAutoPilot => running and not(autoPilotActive)
      | SendAutoPilotStop => running and autoPilotActive and sent < 4
      | SpawnWithStrategy => running and sent < 4
      | SpawnWithoutStrategy => running and sent < 4
      | SendKill => running
      | SendPoisonPill => running
      | StopTarget => running
      | SendIdentifyFromAnotherThread => sent < 4
      | SendKillFromAnotherThread => running
      | StopWithMessageInHand => running and sent < 4
      | WatchStoppedWithNonEmptyQueue => not(running) and not(watched) and sent < 4
      | ReplyToSender => running and not(autoPilotActive) and queued == 0 and sent < 4
      | ReplyToAskFuture => running and not(autoPilotActive) and queued == 0 and sent < 4
      | Idle => sent >= 4
    }

  action applyEvent(event: Event, fault: Mutation): bool = {
    val senderFails = failsFromAnotherThread(event, fault)
    val identifyEvent = event == SendIdentify or event == SendIdentifyFromAnotherThread
    val dropsIdentify = fault == SkipStoppedThreadIdentity and event == SendIdentifyFromAnotherThread and not(running)
    val identify = identifyEvent and not(senderFails or dropsIdentify)
    val kill = (event == SendKill or event == SendKillFromAnotherThread) and not(senderFails)
    val queuesKill = event == SendKill and fault == QueueKill
    val queuesIdentify = identify and running and fault == QueueIdentify
    val plain = event == SendMessage or queuesKill
    val endAutoPilot = event == SendAutoPilotStop
    val inHand = event == StopWithMessageInHand
    val spawnsWithStrategy = event == SpawnWithStrategy
    val spawns = spawnsWithStrategy or event == SpawnWithoutStrategy
    val stops = (kill and not(queuesKill)) or event == SendPoisonPill or event == StopTarget or inHand
    val watchesStopped = event == WatchStoppedWithNonEmptyQueue
    val lateTerminated = watchesStopped and fault != DropLateTerminated
    val repliesToSender = event == ReplyToSender
    val repliesToFuture = event == ReplyToAskFuture
    val usesStaleSender = fault == UseStaleReplySender and expected.repliedToSender + expected.repliedToFuture > 0
    val entersQueue = (running and plain) or endAutoPilot or inHand
    val pilotRuns = (running and plain and autoPilotActive) or endAutoPilot
    val pilotContinues = event == SendMessage and running and fault == ContinueAutoPilot
    val toDrain = queued + (if (inHand) 2 else 0)
    val keepsQueue = not(inHand) and (fault == KeepQueue or fault == KeepQueueButCount)
    val losesInHand = inHand and (fault == LoseInHand or fault == LoseInHandButCount)
    val drained =
      if (not(stops) or keepsQueue) 0
      else if (losesInHand) queued
      else toDrain
    // These controls isolate dropped letters from the ordering of Terminated.
    val reportsFullDrain =
      (not(inHand) and fault == KeepQueueButCount) or (inHand and fault == LoseInHandButCount)
    val drainedBeforeTerminated =
      if (not(inHand) and fault == TerminatedFirst) 0
      else if (reportsFullDrain) toDrain
      else drained
    all {
      running' = (running and not(stops)),
      watched' = (watched or event == WatchTarget or watchesStopped),
      queued' = queued + countIf(entersQueue or queuesIdentify),
      deadLetters' = deadLetters + drained + countIf(not(running) and plain),
      terminated' = terminated + countIf((stops and watched) or lateTerminated),
      identified' = identified + countIf(identify and running and not(queuesIdentify) and fault != SkipLiveIdentity),
      unidentified' = unidentified + countIf(identify and not(running)),
      sent' = sent + countIf(plain or identifyEvent or endAutoPilot or spawns or inHand or senderFails
        or watchesStopped or repliesToSender or repliesToFuture),
      senderFailed' = (senderFailed or senderFails),
      lettersBeforeTerminated' =
        if (lateTerminated) deadLetters
        else if (not(stops)) lettersBeforeTerminated
        else if (watched) deadLetters + drainedBeforeTerminated
        else 0,
      killErrors' = killErrors + countIf(kill and stops and fault != SilentKill),
      autoPilotActive' = ((autoPilotActive or event == SetAutoPilot) and not(endAutoPilot)),
      autoPilotHandled' = autoPilotHandled + countIf(pilotRuns or pilotContinues),
      spawnedChildren' = spawnedChildren + countIf(spawns),
      supervisedChildren' = supervisedChildren + countIf(spawnsWithStrategy and fault != IgnoreStrategy),
      nonEmptyWatchOrdered' = nonEmptyWatchOrdered + countIf(lateTerminated),
      repliedToSender' = repliedToSender + countIf(repliesToSender and not(usesStaleSender)),
      repliedToFuture' = repliedToFuture + countIf(repliesToFuture),
      expected' = {
        queued: expected.queued + countIf((running and event == SendMessage) or endAutoPilot or inHand),
        liveIdentifies: expected.liveIdentifies + countIf(identifyEvent and running),
        stoppedIdentifies: expected.stoppedIdentifies + countIf(identifyEvent and not(running)),
        killReceived: expected.killReceived or kill,
        autoPilotHandled: expected.autoPilotHandled + countIf((running and event == SendMessage and autoPilotActive) or endAutoPilot),
        supervisedChildren: expected.supervisedChildren + countIf(spawnsWithStrategy),
        nonEmptyWatchOrdered: expected.nonEmptyWatchOrdered + countIf(watchesStopped),
        repliedToSender: expected.repliedToSender + countIf(repliesToSender),
        repliedToFuture: expected.repliedToFuture + countIf(repliesToFuture),
      },
    }
  }

  action take(event: Event, fault: Mutation): bool = all {
    canTake(event, fault),
    applyEvent(event, fault),
  }

  // Apalache checks one symbolic transition over the enabled events.
  // The named replay actions use the same guards and updates.
  action step = {
    nondet event = events.filter(e => canTake(e, mutation)).oneOf()
    applyEvent(event, mutation)
  }

  action watchTarget = take(WatchTarget, mutation)
  action sendMessage = take(SendMessage, mutation)
  action sendIdentify = take(SendIdentify, mutation)

  // TestKit.scala:130-141: SetAutoPilot installs the pilot without entering the
  // queue. NoAutoPilot ends the pilot after handling the current message.
  action setAutoPilot = take(SetAutoPilot, mutation)
  action sendAutoPilotStop = take(SendAutoPilotStop, mutation)

  // TestKit.scala:131-134,884-916: childActorOf consumes the returned child
  // ref and registers the supervisor strategy when one was supplied.
  action spawnChild(withStrategy: bool): bool =
    take(if (withStrategy) SpawnWithStrategy else SpawnWithoutStrategy, mutation)

  action sendKill = take(SendKill, mutation)
  action sendPoisonPill = take(SendPoisonPill, mutation)
  action stopTarget = take(StopTarget, mutation)
  action sendIdentifyFromAnotherThread = take(SendIdentifyFromAnotherThread, mutation)
  action sendKillFromAnotherThread = take(SendKillFromAnotherThread, mutation)
  action stopWithAMessageInHand = take(StopWithMessageInHand, mutation)
  action watchStoppedWithNonEmptyQueue = take(WatchStoppedWithNonEmptyQueue, mutation)
  action replyToSender = take(ReplyToSender, mutation)
  action replyToAskFuture = take(ReplyToAskFuture, mutation)

  action stopBugKeepsTheQueue = take(StopTarget, KeepQueue)
  action sendFromAnotherThreadBugSenderFails = take(SendIdentifyFromAnotherThread, FailSender)
  action stopWithAMessageInHandBugKeepsIt = take(StopWithMessageInHand, LoseInHand)
  action sendKillBugSilent = take(SendKill, SilentKill)
  action sendIdentifyBugNoReply = take(SendIdentify, SkipLiveIdentity)
  action sendMessageBugAutoPilotContinues = all {
    running,
    not(autoPilotActive),
    take(SendMessage, ContinueAutoPilot),
  }
  action spawnChildBugIgnoresStrategy = take(SpawnWithStrategy, IgnoreStrategy)
  action stopBugTerminatedFirst = take(StopTarget, TerminatedFirst)
  action sendKillBugQueued = take(SendKill, QueueKill)
  action sendIdentifyBugQueued = take(SendIdentify, QueueIdentify)

  val lettersOnlyAfterTheStop = running implies deadLetters == 0
  val queueLeftToDeadLetters = not(running) implies deadLetters >= queued
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val senderNeverFails = not(senderFailed)
  val queueBeforeTerminated = terminated > 0 implies lettersBeforeTerminated >= queued
  val killLogsOneError = killErrors == (if (expected.killReceived) 1 else 0)
  val killStopsTarget = expected.killReceived implies not(running)
  val identifyAnswered = identified == expected.liveIdentifies and unidentified == expected.stoppedIdentifies
  val queueMatchesContract = queued == expected.queued
  val autoPilotMatchesContract = autoPilotHandled == expected.autoPilotHandled
  val supervisedMatchesContract =
    supervisedChildren == expected.supervisedChildren and supervisedChildren <= spawnedChildren
  val nonEmptyWatchMatchesContract = nonEmptyWatchOrdered == expected.nonEmptyWatchOrdered
  val replyMatchesContract = repliedToSender == expected.repliedToSender and repliedToFuture == expected.repliedToFuture
  val invariant =
    lettersOnlyAfterTheStop and queueLeftToDeadLetters and watcherToldOnce and senderNeverFails
      and queueBeforeTerminated and killLogsOneError and killStopsTarget and identifyAnswered
      and queueMatchesContract and autoPilotMatchesContract and supervisedMatchesContract
      and nonEmptyWatchMatchesContract and replyMatchesContract

  run identifyIsAnsweredByTheTargetTest =
    init
      .then(sendIdentify)
      .then(sendMessage)
      .then(sendPoisonPill)
      .then(sendIdentify)
      .expect(not(running) and identified == 1 and unidentified == 1 and deadLetters == 1)

  run killStopsTheWatchedTargetTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendMessage)
      .then(sendKill)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 3 and lettersBeforeTerminated == 2 and killErrors == 1)

  run stopLeavesTheQueueToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendIdentify)
      .then(stopTarget)
      .expect(not(running) and terminated == 1 and identified == 1 and deadLetters == 1 and lettersBeforeTerminated == 1 and killErrors == 0)

  run identifyFromAnotherThreadIsAnsweredTest =
    init
      .then(sendMessage)
      .then(sendIdentifyFromAnotherThread)
      .then(sendMessage)
      .expect(running and identified == 1 and deadLetters == 0 and not(senderFailed))

  run identifyFromAnotherThreadAfterStopIsAnsweredTest =
    init
      .then(stopTarget)
      .then(sendIdentifyFromAnotherThread)
      .expect(not(running) and identified == 0 and unidentified == 1 and not(senderFailed) and invariant)

  run killFromAnotherThreadStopsTheWatchedTargetTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendKillFromAnotherThread)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 2 and lettersBeforeTerminated == 1 and killErrors == 1 and not(senderFailed))

  run messageInHandGoesToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopWithAMessageInHand)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 4 and lettersBeforeTerminated == 3)

  run autoPilotChainsUntilNoAutoPilotTest =
    init
      .then(setAutoPilot)
      .then(sendMessage)
      .then(sendAutoPilotStop)
      .then(sendMessage)
      .expect(running and not(autoPilotActive) and autoPilotHandled == 2 and queued == 3 and invariant)

  run spawnChildWithStrategyTest =
    init
      .then(spawnChild(true))
      .then(spawnChild(false))
      .expect(running and spawnedChildren == 2 and supervisedChildren == 1 and queued == 0 and invariant)

  run bugTerminatedFirstTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopBugTerminatedFirst)
      .expect(not(running) and deadLetters == 1 and lettersBeforeTerminated == 0 and not(queueBeforeTerminated) and not(invariant))

  run bugQueueIsKeptTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopBugKeepsTheQueue)
      .expect(not(running) and deadLetters == 0 and not(queueLeftToDeadLetters) and not(queueBeforeTerminated) and not(invariant))

  run bugSenderEntersTheSystemTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendFromAnotherThreadBugSenderFails)
      .expect(running and senderFailed and terminated == 0 and not(senderNeverFails) and not(invariant))

  run bugMessageInHandIsKeptTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopWithAMessageInHandBugKeepsIt)
      .expect(not(running) and deadLetters == 1 and not(queueLeftToDeadLetters) and not(invariant))

  run bugKillIsSilentTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendKillBugSilent)
      .expect(not(running) and expected.killReceived and killErrors == 0 and not(killLogsOneError) and not(invariant))

  run bugKillIsQueuedTest =
    init
      .then(sendKillBugQueued)
      .expect(running and queued == 1 and not(killStopsTarget) and not(invariant))

  run bugIdentifyNoReplyTest =
    init
      .then(sendIdentifyBugNoReply)
      .expect(running and expected.liveIdentifies == 1 and identified == 0 and not(identifyAnswered) and not(invariant))

  run bugStoppedThreadIdentifyNoReplyTest =
    init
      .then(stopTarget)
      .then(take(SendIdentifyFromAnotherThread, SkipStoppedThreadIdentity))
      .expect(not(running) and unidentified == 0 and not(senderFailed) and not(identifyAnswered) and not(invariant))

  run bugIdentifyIsQueuedTest =
    init
      .then(sendIdentifyBugQueued)
      .expect(running and queued == 1 and not(identifyAnswered) and not(queueMatchesContract) and not(invariant))

  run bugAutoPilotContinuesAfterStopTest =
    init
      .then(setAutoPilot)
      .then(sendAutoPilotStop)
      .then(sendMessageBugAutoPilotContinues)
      .expect(running and not(autoPilotActive) and autoPilotHandled == 2 and not(autoPilotMatchesContract) and not(invariant))

  run bugSpawnIgnoresStrategyTest =
    init
      .then(spawnChildBugIgnoresStrategy)
      .expect(running and spawnedChildren == 1 and supervisedChildren == 0 and not(supervisedMatchesContract) and not(invariant))

  run watchWhenQueueNonEmptyPreservesOrderTest =
    init
      .then(sendMessage)
      .then(stopTarget)
      .then(watchStoppedWithNonEmptyQueue)
      .expect(not(running) and watched and terminated == 1 and nonEmptyWatchOrdered == 1 and invariant)

  run lastSenderReplyOrderTest =
    init
      .then(replyToSender)
      .then(replyToAskFuture)
      .then(replyToSender)
      .expect(running and repliedToFuture == 1 and repliedToSender == 2 and invariant)

  run bugWatchNonEmptyDropsTerminatedTest =
    init
      .then(sendMessage)
      .then(stopTarget)
      .then(take(WatchStoppedWithNonEmptyQueue, DropLateTerminated))
      .expect(not(running) and watched and terminated == 0 and nonEmptyWatchOrdered == 0
        and not(nonEmptyWatchMatchesContract) and not(invariant))

  run bugReplyUsesStaleSenderTest =
    init
      .then(replyToSender)
      .then(replyToAskFuture)
      .then(take(ReplyToSender, UseStaleReplySender))
      .expect(running and repliedToSender == 1 and repliedToFuture == 1
        and not(replyMatchesContract) and not(invariant))
}
