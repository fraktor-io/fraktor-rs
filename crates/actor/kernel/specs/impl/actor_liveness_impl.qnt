// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// actor_liveness: what another thread is told when it asks whether an actor has
// ended, at each point of the actor's life (#2455). The question is
// `SharedTables::is_live`
// (crates/actor/kernel/src/kernel/executor/executor_value.rs). It stands behind
// `ActorSystem::is_actor_terminated`, `ActorContext::is_terminated`,
// `function_ref_watch`, `ActorEventBus::subscribe` and the wait of the
// coordinated shutdown, and behind the lookup of a path
// (`resolve_actor_ref`).
//
// A run takes the actor out of its mailbox and puts it back at its end. The
// question looked for the actor in its mailbox, or in a frame, which is a
// message or a hook that runs now. In between the actor is in neither, and it
// was called ended.
//
// The answer then was: the mailbox is open, or a frame runs. A forced end that
// came between two frames of one run made it false, and the next frame made it
// true again (#3870). A run enters a frame after it has taken a message, and one
// for each of the two hooks of a restart.
//
// Pekko v2.0.0, in actor/src/main/scala/org/apache/pekko/:
//   actor/dungeon/Dispatch.scala:71, `isTerminated`: the mailbox is closed.
//     That does not depend on what the actor does now.
//   dispatch/Mailbox.scala:142 (`isClosed`), :199 (`becomeClosed`): a closed
//     mailbox stays closed.
//   dispatch/Mailbox.scala:262-274 (`run`), :277-292 (`processMailbox`): a run
//     takes one message after the other. The mailbox is open meanwhile.
//   dispatch/Mailbox.scala:279-282: `dequeue`, then `actor.invoke`. Only the
//     actor's own run closes the mailbox (`dungeon/FaultHandling.scala:261`), so
//     it cannot close in between.
//   actor/dungeon/FaultHandling.scala:92-119, `faultRecreate`, and :278-302,
//     `finishRecreate`: `preRestart`, then the new instance and `postRestart`,
//     in one run.
//   actor/FaultHandling.scala:447-451, `restartChild`: a sibling of the actor
//     that failed is suspended first and then restarted (`asksToRestart`).
//   actor/dungeon/FaultHandling.scala:247-276, `finishTerminate`: `postStop`,
//     then `dispatcher.detach`, which closes the mailbox, then the parent and
//     the watchers are told. So the actor lives in `postStop`, and whoever is
//     told of the end finds that it has ended.
//   dispatch/AbstractDispatcher.scala:279-284, `unregister`: the close itself.
//   actor/ActorRefProvider.scala:545-606 (`rootGuardian`, `guardian`,
//     `systemGuardian`): a guardian is a `LocalActorRef` like any other, so the
//     same question is asked of it (#2574).
//   actor/dungeon/FaultHandling.scala:180-212, `terminate`: an actor with
//     children stops them first, and ends only after the last of them has gone.
//     So `/user` ends after its parent has removed the actor (`guardianEnds`).
//
// Changed on purpose, with the reason:
//   - The state has the place of the actor (`at`), and the answer looks at it only
//     behind a forced end. Pekko has no such place: an `ActorCell` stays where it
//     is, and a run only holds its mailbox. The kernel moves the cell out of the
//     mailbox, so that a run needs no lock while the actor's code runs.
//   - `cutsOff` has no original. A failure that must not be survived ends the
//     system at once: the executor takes its table away and closes every
//     mailbox. In Pekko the process exits, or `/user` is stopped like any other
//     actor (actor/ActorSystem.scala:894-896). A run that has the actor then
//     goes on to its end, and may enter one more frame. So the actor lives until
//     that run lets go of it, although its mailbox is closed (#102, #3870). It is
//     one step here. In the code the table goes first, and a run between two
//     messages may take one more until its mailbox closes.
//   - `givesUpStart` has no original. Whoever creates an actor gives its start up
//     when the dispatcher refuses it, and the mailbox may have started by then, so a
//     run may have the actor (`SharedTables::abort_rejected_router_head`). In Pekko
//     the creation throws (dispatch/Dispatcher.scala:146-171) and frees the name
//     (actor/dungeon/Children.scala:330-338), and nobody closes the mailbox. Here the
//     mailbox closes for good, and then the end is told. So the actor has ended from
//     then on, as `isTerminated` answers of every closed mailbox, although the run
//     goes on to its end and may enter one more frame (#3870). A run that was in the
//     middle of a stop tells of the end once more.
//   - `guardianEnds` is one step: `/user` closes its mailbox and then tells of
//     its end, as `closes` and `leaves` do for the actor, and nobody asks in
//     between. A forced end closes the mailbox of `/user` and tells nobody.
//   - The table of the executor (`inTable`) has no counterpart in the question.
//     It is in the state because an actor stays in it for a while after its end.
//
// What an asker may be told is the contract in
// `../boundary/actor_liveness_boundary.qnt`.
//
// Outside of this model: `RepointableActorRef.isTerminated` answers `false` for
// an actor that is not attached yet (actor/RepointableActorRef.scala:258-260).
// Such an actor has an open mailbox here too. The answers for a function
// reference are in `function_ref.qnt`. What happens between a question and what
// the caller does with the answer is #2520.
//
// Rust-specific transitions:
//   (1) in-flight: a run holds the actor and runs no code of it (`between`,
//       `taken`, `restarting`, `stopped`, `told`). A forced end and the end of a
//       start that is given up may both come there.
//   (2) unwound before completion: a message or a hook that panics ends its
//       frame in a `Drop`, so it leaves by the step of one that returns.
//   (3) callback re-entry: a termination callback runs in `told`, and may ask.
//
// `quint verify` proves the invariant by induction, in the module
// `actor_liveness_induction` at the end of this file.
module actor_liveness_impl {
  import actor_liveness_rules as contract from "../boundary/actor_liveness_boundary"

  type Actor = {
    at: str,
    // A message waits in the queue, and the actor has been asked to stop.
    queued: bool,
    stopping: bool,
    // The parent has asked the actor to restart, and no run has begun with it.
    restarting: bool,
    mailboxClosed: bool,
    // Its creator has given its start up, and has told of its end.
    givenUp: bool,
    inTable: bool,
    // The parent still holds this child's name until it handles
    // `DeathWatchNotification` (`dungeon/FaultHandling.scala:327-328`, #2607).
    heldByParent: bool,
    // What another thread is told now, and whether the path leads it to the actor.
    live: bool,
    found: bool,
  }

  // In its mailbox. No run has it.
  pure val Parked = "parked"
  // A run has it, and asks the queue for the next message.
  pure val Between = "between"
  // The run has taken a message out of the queue, and `receive` has not begun.
  pure val Taken = "taken"
  // Its frames: `receive`, `postStop`, and the hooks of a restart.
  pure val Message = "message"
  pure val Hook = "hook"
  pure val PreRestart = "preRestart"
  pure val PostRestart = "postRestart"
  // `preRestart` has returned, and `postRestart` has not begun.
  pure val Restarting = "restarting"
  // `postStop` has returned. The mailbox is still open.
  pure val Stopped = "stopped"
  // The mailbox has closed, and the parent and the watchers are told.
  pure val Told = "told"
  // No run has it any more.
  pure val Over = "over"

  var actor: Actor
  // The built-in `/user` above the actor (#2574, ActorRefProvider.scala:565-591):
  // whether its mailbox has closed, whether its end has been told, and what
  // another thread is told now.
  var guardianClosed: bool
  var guardianTold: bool
  var guardianLive: bool
  // What the askers have heard until now.
  var seen: contract::Contract

  pure def runsAFrame(a: Actor): bool = Set(Message, Hook, PreRestart, PostRestart).contains(a.at)

  // A run has the actor, and has not ended it.
  pure def isInARun(a: Actor): bool = not(Set(Parked, Told, Over).contains(a.at))

  // A forced end has closed the mailbox, and nobody is told.
  pure def isCutOff(a: Actor): bool = a.mailboxClosed and not(a.givenUp)

  // The question. A forced end does not take the actor from the run that has it. The
  // end of a start that is given up does, because it is told.
  pure def isLive(a: Actor): bool = not(a.mailboxClosed) or (isInARun(a) and not(a.givenUp))

  // Whoever is told of the end has been told, or nobody is left to be told.
  pure def isOver(a: Actor): bool = Set(Told, Over).contains(a.at) or a.givenUp

  // Where the run goes on: a restart was asked for before a stop, and both go
  // before the next message. With nothing asked for it goes on at `otherwise`.
  pure def goesOn(a: Actor, otherwise: str): Actor =
    if (a.mailboxClosed) { ...a, at: Over }
    else if (a.restarting) { ...a, at: PreRestart, restarting: false }
    else if (a.stopping) { ...a, at: Hook }
    else { ...a, at: otherwise }

  // Another thread asks about the actor and about `/user`, and gets `answer` and
  // `guardianAnswer`. A path lookup walks the parent's children container
  // (`ActorRefProvider.scala:636-655`, `Children.scala:230-245`).
  action asks(after: Actor, answer: bool, closed: bool, isTold: bool, guardianAnswer: bool): bool = all {
    actor' = { ...after, live: answer, found: after.heldByParent },
    guardianClosed' = closed,
    guardianTold' = isTold,
    guardianLive' = guardianAnswer,
    seen' = {
      actor: contract::asked(
        seen.actor,
        { isOpen: not(after.mailboxClosed), runsCode: runsAFrame(after), over: isOver(after) },
        answer
      ),
      guardian: contract::asked(seen.guardian, { isOpen: not(closed), runsCode: false, over: isTold }, guardianAnswer),
    },
  }

  // The question about the actor is answered by `answer`. Nothing happens to
  // `/user`.
  action answers(after: Actor, answer: bool): bool =
    asks(after, answer, guardianClosed, guardianTold, guardianLive)

  // Another thread asks after each step.
  action becomes(after: Actor): bool = answers(after, isLive(after))

  action init = all {
    actor' = {
      at: Parked, queued: false, stopping: false, restarting: false, mailboxClosed: false, givenUp: false,
      inTable: true, heldByParent: true,
      live: true, found: true,
    },
    guardianClosed' = false,
    guardianTold' = false,
    guardianLive' = true,
    seen' = contract::FRESH,
  }

  // A message arrives. A closed mailbox refuses it.
  action sends = all {
    not(actor.queued),
    not(actor.mailboxClosed),
    becomes({ ...actor, queued: true }),
  }

  // The actor is asked to stop. The request waits like a message.
  action asksToStop = all {
    not(actor.stopping),
    not(actor.mailboxClosed),
    becomes({ ...actor, stopping: true }),
  }

  // The parent restarts the actor because a sibling of it has failed.
  action asksToRestart = all {
    not(actor.restarting),
    not(actor.stopping),
    not(actor.mailboxClosed),
    becomes({ ...actor, restarting: true }),
  }

  // A run takes the actor out of its mailbox. It looks at what the actor has been
  // asked for before it asks for a message.
  action startsRun = all {
    actor.at == Parked,
    actor.queued or actor.stopping or actor.restarting,
    becomes(goesOn(actor, Between)),
  }

  // The run finds a message.
  action takes = all {
    actor.at == Between,
    actor.queued,
    becomes({ ...actor, at: Taken, queued: false }),
  }

  // The actor receives the message, also when the system has ended meanwhile.
  action receives = all {
    actor.at == Taken,
    becomes({ ...actor, at: Message }),
  }

  // The run finds no message and puts the actor back. A closed mailbox does not
  // take it back. When the actor has been asked to stop or to restart meanwhile,
  // the next run starts at once.
  action findsNothing = all {
    actor.at == Between,
    not(actor.queued),
    becomes(goesOn(actor, Parked)),
  }

  // `receive` returns, and the run goes on. A run that was cut off ends.
  action receiveReturns = all {
    actor.at == Message,
    becomes(goesOn(actor, Between)),
  }

  action preRestartReturns = all {
    actor.at == PreRestart,
    becomes({ ...actor, at: Restarting }),
  }

  // The new instance takes over, also when the system has ended meanwhile.
  action restarts = all {
    actor.at == Restarting,
    becomes({ ...actor, at: PostRestart }),
  }

  action postRestartReturns = all {
    actor.at == PostRestart,
    becomes(goesOn(actor, Between)),
  }

  // An actor whose start was given up has a closed mailbox already, and its run goes on
  // to tell of the end.
  action postStopReturns = all {
    actor.at == Hook,
    becomes({ ...actor, at: if (isCutOff(actor)) Over else if (actor.givenUp) Told else Stopped }),
  }

  // The mailbox closes, and then the others are told. After an end of the
  // system nobody is left to be told.
  action closes = all {
    actor.at == Stopped,
    becomes({ ...actor, at: if (isCutOff(actor)) Over else Told, mailboxClosed: true, queued: false }),
  }

  // The actor leaves the table, and its run ends. Its parent still holds its
  // name until it handles `DeathWatchNotification`.
  action leaves = all {
    actor.at == Told,
    becomes({ ...actor, at: Over, inTable: false }),
  }

  // The parent handles `DeathWatchNotification` and removes the child's name
  // (`dungeon/FaultHandling.scala:327-328`, #2607).
  action parentRemoves = all {
    actor.at == Over,
    actor.heldByParent,
    becomes({ ...actor, heldByParent: false }),
  }

  // A failure that must not be survived ends the system under the actor.
  // `/user` ends with it, and nobody is told.
  action cutsOff = {
    val after = { ...actor, at: if (actor.at == Parked) Over else actor.at, queued: false, mailboxClosed: true,
                  inTable: false, heldByParent: false }
    all {
      not(actor.mailboxClosed),
      asks(after, isLive(after), true, guardianTold, false),
    }
  }

  // The creator of the actor gives its start up, and tells of its end. It takes the
  // actor from its parent and out of the table. A run that has it goes on to its end.
  action givesUpStart = all {
    not(actor.mailboxClosed),
    becomes({ ...actor, at: if (actor.at == Parked) Over else actor.at, queued: false, mailboxClosed: true,
              givenUp: true, heldByParent: false, inTable: false }),
  }

  // `/user` is asked to stop. Its children have gone, so it ends, and whoever
  // watches it is told (#2574).
  action guardianEnds = all {
    actor.at == Over,
    not(actor.heldByParent),
    not(guardianClosed),
    asks(actor, actor.live, true, true, false),
  }

  action step = any {
    sends,
    asksToStop,
    asksToRestart,
    startsRun,
    takes,
    receives,
    findsNothing,
    receiveReturns,
    preRestartReturns,
    restarts,
    postRestartReturns,
    postStopReturns,
    closes,
    leaves,
    parentRemoves,
    guardianEnds,
    cutsOff,
    givesUpStart,
  }

  // The system goes on. A random trace of `step` ends early in `cutsOff`, so the
  // replay takes longer ones from here.
  action stepOfARunningSystem = any {
    sends,
    asksToStop,
    asksToRestart,
    startsRun,
    takes,
    receives,
    findsNothing,
    receiveReturns,
    preRestartReturns,
    restarts,
    postRestartReturns,
    postStopReturns,
    closes,
    leaves,
    parentRemoves,
    guardianEnds,
  }

  // The start is given up while the system goes on. In a random trace of `step` that is
  // rare in a run, because the trace ends early in one of the two ends that close the
  // mailbox.
  action stepWithAStartThatIsGivenUp = any {
    sends,
    asksToStop,
    asksToRestart,
    startsRun,
    takes,
    receives,
    findsNothing,
    receiveReturns,
    preRestartReturns,
    restarts,
    postRestartReturns,
    postStopReturns,
    closes,
    leaves,
    guardianEnds,
    givesUpStart,
  }

  // Whoever asks for a stop or a restart does so between two messages. In a random
  // trace of the steps above that is rare, because the request comes earlier.
  action asksBetweenTwoMessages = all {
    actor.at == Between,
    any { asksToStop, asksToRestart },
  }

  action stepWithRequestsBetweenMessages = any {
    sends,
    asksBetweenTwoMessages,
    startsRun,
    takes,
    receives,
    findsNothing,
    receiveReturns,
    preRestartReturns,
    restarts,
    postRestartReturns,
    postStopReturns,
    closes,
    leaves,
  }

  // An actor that has not closed its mailbox lives, whatever it does now, and
  // its path leads to it.
  val anOpenMailboxMeansLive = not(actor.mailboxClosed) implies (actor.live and actor.found)

  // Path lookup answers the child exactly while its parent holds its name (#2607).
  val lookupMatchesParentContainer = actor.found == actor.heldByParent

  // Code of the actor runs only in an actor that lives, unless its start was given up
  // and its end told meanwhile.
  val codeRunsInALiveActor = (runsAFrame(actor) and not(actor.givenUp)) implies actor.live

  // Whoever is told of the end finds that the actor has ended, also while the last run of
  // an actor whose start was given up goes on.
  val whoIsToldFindsItEnded = isOver(actor) implies not(actor.live)

  // An actor that has ended does not come back.
  val anEndIsFinal = seen.actor.saidEnded implies not(actor.live)

  // `/user` lives until its mailbox closes, and whoever is told of its end finds
  // that it has ended (#2574).
  val guardianLivesUntilItsMailboxCloses = guardianLive == not(guardianClosed)
  val guardianLivenessMatchesTold = guardianTold implies not(guardianLive)

  // `/user` does not end before its children have gone.
  val guardianEndsLast = guardianClosed implies actor.mailboxClosed

  // The askers are told what the contract promises.
  invariant contractKept = contract::contractHolds(seen)

  val invariant = all {
    contractKept,
    anOpenMailboxMeansLive,
    lookupMatchesParentContainer,
    codeRunsInALiveActor,
    whoIsToldFindsItEnded,
    anEndIsFinal,
    guardianLivesUntilItsMailboxCloses,
    guardianLivenessMatchesTold,
    guardianEndsLast,
  }

  // An actor in the middle of a run: it has received one message, and the run
  // asks for the next.
  action betweenTwoMessages =
    init.then(sends).then(startsRun).then(takes).then(receives).then(receiveReturns)

  // An actor in the middle of a run that has taken a message for it.
  action beforeAMessage = init.then(sends).then(startsRun).then(takes)

  // An actor in the middle of a restart.
  action betweenTheHooks = init.then(asksToRestart).then(startsRun).then(preRestartReturns)

  // The defect: the actor lives between two messages, and goes back to its
  // mailbox.
  run anActorLivesBetweenTwoMessagesTest =
    betweenTwoMessages
      .then(all { assert(actor.at == Between and actor.live), findsNothing })
      .expect(actor.at == Parked and actor.live and not(seen.actor.saidEnded) and invariant)

  // The actor lives in `postStop` and after it, until its mailbox closes.
  // Its path still finds it until the parent handles its termination (#2607).
  run anActorLivesUntilItsMailboxClosesTest =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(all { assert(actor.at == Hook and actor.live and actor.found), postStopReturns })
      .then(all { assert(actor.at == Stopped and actor.live and actor.found), closes })
      .then(all { assert(actor.at == Told and actor.inTable and not(actor.live) and actor.found), leaves })
      .then(all { assert(actor.at == Over and not(actor.live) and actor.heldByParent and actor.found), parentRemoves })
      .expect(actor.at == Over and not(actor.live) and not(actor.heldByParent) and not(actor.found) and invariant)

  // A message that waits when the actor is asked to stop is not received.
  run aRequestToStopGoesFirstTest =
    init
      .then(sends)
      .then(asksToStop)
      .then(startsRun)
      .expect(actor.at == Hook and actor.queued and invariant)

  // The end of the system closes the mailbox under a message. The actor lives
  // until the message returns.
  run aFrameOutlivesTheEndOfTheSystemTest =
    init
      .then(sends)
      .then(startsRun)
      .then(takes)
      .then(receives)
      .then(cutsOff)
      .then(all { assert(actor.mailboxClosed and actor.live), receiveReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // Between two messages nothing of the actor runs. It lives until the run lets go
  // of it all the same: the run may have a message in its hand.
  run anActorThatIsCutOffBetweenTwoMessagesLivesUntilItsRunEndsTest =
    betweenTwoMessages
      .then(cutsOff)
      .then(all { assert(actor.at == Between and actor.live), findsNothing })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The system ends after the run has taken a message and before the actor
  // receives it (#3870).
  run anActorThatIsCutOffBeforeAMessageLivesUntilItReturnsTest =
    beforeAMessage
      .then(cutsOff)
      .then(all { assert(actor.at == Taken and actor.mailboxClosed and actor.live), receives })
      .then(all { assert(actor.at == Message and actor.live), receiveReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The system ends between the two hooks of a restart (#3870).
  run anActorThatIsCutOffBetweenTheHooksLivesUntilItHasRestartedTest =
    betweenTheHooks
      .then(cutsOff)
      .then(all { assert(actor.at == Restarting and actor.mailboxClosed and actor.live), restarts })
      .then(all { assert(actor.at == PostRestart and actor.live), postRestartReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The start is given up while the actor receives a message. Its end has been told, so it
  // has ended, although the message has not returned (#3870).
  run anActorWhoseStartIsGivenUpInAMessageHasEndedTest =
    beforeAMessage
      .then(receives)
      .then(givesUpStart)
      .then(all { assert(actor.at == Message and actor.mailboxClosed and not(actor.live)), receiveReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The start is given up while the run has a message in its hand. The actor receives it
  // all the same, and does not come back to life.
  run anActorWhoseStartIsGivenUpBeforeAMessageStaysEndedTest =
    beforeAMessage
      .then(givesUpStart)
      .then(all { assert(actor.at == Taken and not(actor.live)), receives })
      .then(all { assert(actor.at == Message and not(actor.live)), receiveReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The same between the two hooks of a restart.
  run anActorWhoseStartIsGivenUpBetweenTheHooksStaysEndedTest =
    betweenTheHooks
      .then(givesUpStart)
      .then(all { assert(actor.at == Restarting and not(actor.live)), restarts })
      .then(all { assert(actor.at == PostRestart and not(actor.live)), postRestartReturns })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // The start is given up in `postStop`. The run tells of the end once more, and whoever
  // is told finds that the actor has ended both times.
  run anActorWhoseStartIsGivenUpInPostStopTellsAgainTest =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(givesUpStart)
      .then(all { assert(actor.at == Hook and not(actor.live)), postStopReturns })
      .then(all { assert(actor.at == Told and not(actor.live)), leaves })
      .expect(actor.at == Over and not(actor.live) and invariant)

  // A restart that was asked for first goes before the stop.
  run aRestartGoesBeforeALaterStopTest =
    betweenTheHooks
      .then(asksToStop)
      .then(restarts)
      .then(postRestartReturns)
      .expect(actor.at == Hook and actor.live and invariant)

  // Negative-control bug actions (#1876, not wired into `step`).

  // The question before this change: is the actor in its mailbox, or in a frame?
  pure def isThereBug(a: Actor): bool = a.at == Parked or runsAFrame(a)
  // The question before #3870: is the mailbox open, or does a frame run? A run
  // that was cut off has neither until it enters its next frame.
  pure def isOpenOrInAFrameBug(a: Actor): bool = (a.inTable and not(a.mailboxClosed)) or runsAFrame(a)
  // The question of Pekko alone, which knows no end that cuts a frame off.
  pure def isOpenBug(a: Actor): bool = not(a.mailboxClosed)
  // Is the actor in the table, or in a frame?
  pure def isInTheTableBug(a: Actor): bool = a.inTable or runsAFrame(a)

  // The watchers are told before the mailbox closes.
  action tellsBugBeforeTheClose = all {
    actor.at == Stopped,
    becomes({ ...actor, at: Told }),
  }

  // The mailbox closes before `postStop`, and the question takes that for the
  // end.
  action startsRunBugClosesFirst = all {
    actor.at == Parked,
    actor.stopping,
    answers({ ...actor, at: Hook, mailboxClosed: true }, false),
  }

  // Negative controls (#1876): broken transitions must violate `invariant`.

  // The defect: a live actor is called ended between two messages.
  run bugALiveActorIsCalledEndedTest =
    betweenTwoMessages
      .then(answers(actor, isThereBug(actor)))
      .expect(not(anOpenMailboxMeansLive) and not(invariant))

  // And the next question finds it alive again.
  run bugAnEndIsTakenBackTest =
    betweenTwoMessages
      .then(answers(actor, isThereBug(actor)))
      .then(findsNothing)
      .expect(actor.live and not(anEndIsFinal) and not(invariant))

  // An actor that was cut off is called ended while its code still runs.
  run bugAFrameRunsInAnEndedActorTest =
    init
      .then(sends)
      .then(startsRun)
      .then(takes)
      .then(receives)
      .then(cutsOff)
      .then(answers(actor, isOpenBug(actor)))
      .expect(not(codeRunsInALiveActor) and not(invariant))

  // The system ends under `actor`, and `isOpenOrInAFrameBug` answers from then on.
  action cutsOffBug = {
    val after = { ...actor, inTable: false, heldByParent: false, queued: false, mailboxClosed: true }
    asks(after, isOpenOrInAFrameBug(after), true, guardianTold, false)
  }

  action goesOnBug(after: Actor): bool = answers(after, isOpenOrInAFrameBug(after))

  // The defect of #3870: ended, then alive in `receive`, then ended.
  run bugAMessageTakesAForcedEndBackTest =
    beforeAMessage
      .then(cutsOffBug)
      .then(all { assert(not(actor.live) and invariant), goesOnBug({ ...actor, at: Message }) })
      .then(all { assert(actor.live and not(anEndIsFinal) and not(contractKept)), goesOnBug({ ...actor, at: Over }) })
      .expect(not(actor.live) and seen.actor.endTakenBack and not(invariant))

  // The same between the two hooks of a restart.
  run bugARestartTakesAForcedEndBackTest =
    betweenTheHooks
      .then(cutsOffBug)
      .then(all { assert(not(actor.live) and invariant), goesOnBug({ ...actor, at: PostRestart }) })
      .then(all { assert(actor.live and not(anEndIsFinal) and not(contractKept)), goesOnBug({ ...actor, at: Over }) })
      .expect(not(actor.live) and seen.actor.endTakenBack and not(invariant))

  // The start of `actor` is given up, and `isOpenOrInAFrameBug` answers from then on.
  action givesUpStartBug =
    goesOnBug({ ...actor, queued: false, mailboxClosed: true, givenUp: true, heldByParent: false, inTable: false })

  // The answer before #3870 to a start that is given up in a message: the end has been
  // told, and the actor lives until the message returns.
  run bugAStartThatIsGivenUpInAMessageLivesOnTest =
    beforeAMessage
      .then(receives)
      .then(givesUpStartBug)
      .expect(
        actor.at == Message and actor.live and codeRunsInALiveActor and not(whoIsToldFindsItEnded)
          and not(contractKept) and not(invariant)
      )

  // The same with the message in the hand of the run: ended, then alive, then ended.
  run bugAMessageTakesTheEndOfAGivenUpStartBackTest =
    beforeAMessage
      .then(givesUpStartBug)
      .then(all { assert(not(actor.live) and invariant), goesOnBug({ ...actor, at: Message }) })
      .then(all { assert(actor.live and not(anEndIsFinal) and not(contractKept)), goesOnBug({ ...actor, at: Over }) })
      .expect(not(actor.live) and seen.actor.endTakenBack and not(invariant))

  // A watcher asks, and is told that the actor lives.
  run bugAWatcherFindsItAliveTest =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(postStopReturns)
      .then(closes)
      .then(answers(actor, isInTheTableBug(actor)))
      .expect(not(whoIsToldFindsItEnded) and not(invariant))

  run bugTheWatchersAreToldFirstTest =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(postStopReturns)
      .then(tellsBugBeforeTheClose)
      .expect(not(whoIsToldFindsItEnded) and not(invariant))

  run bugTheMailboxClosesBeforePostStopTest =
    init
      .then(asksToStop)
      .then(startsRunBugClosesFirst)
      .expect(not(codeRunsInALiveActor) and not(invariant))

  // Negative control of #2607: lookup asks for a live actor, so it stops
  // finding the child as soon as its mailbox closes even though the parent
  // still holds its name.
  action closesBugLookupNeedsLive = all {
    actor.at == Stopped,
    actor' = {
      ...actor,
      at: if (isCutOff(actor)) Over else Told,
      mailboxClosed: true,
      queued: false,
      live: false,
      found: false,
    },
    guardianClosed' = guardianClosed,
    guardianTold' = guardianTold,
    guardianLive' = guardianLive,
    seen' = seen,
  }

  run bugLookupAsksForLiveActorTest =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(postStopReturns)
      .then(closesBugLookupNeedsLive)
      .expect(actor.heldByParent and not(actor.found) and not(lookupMatchesParentContainer) and not(invariant))

  // `/user` ends after the actor has gone, and whoever asks then is told so.
  action endsTheActor =
    init
      .then(asksToStop)
      .then(startsRun)
      .then(postStopReturns)
      .then(closes)
      .then(leaves)
      .then(parentRemoves)

  run guardianLivesUntilItEndsTest =
    endsTheActor
      .then(all { assert(guardianLive and not(guardianTold) and invariant), guardianEnds })
      .expect(not(guardianLive) and guardianClosed and guardianTold and invariant)

  // The end of the system takes `/user` along, and nobody is told.
  run guardianIsCutOffWithTheSystemTest =
    init
      .then(cutsOff)
      .expect(not(guardianLive) and guardianClosed and not(guardianTold) and invariant)

  // Negative controls of #2574.

  // The defect: a guardian that runs is called ended.
  action bugGuardianCalledEndedWhileRunning = all {
    not(guardianClosed),
    asks(actor, actor.live, guardianClosed, guardianTold, false),
  }

  // A guardian that has ended is called live.
  action bugGuardianOutlivesItsEnd = all {
    actor.at == Over,
    not(guardianClosed),
    asks(actor, actor.live, true, true, true),
  }

  run bugGuardianCalledEndedWhileRunningTest =
    init
      .then(bugGuardianCalledEndedWhileRunning)
      .expect(not(guardianLivesUntilItsMailboxCloses) and not(contractKept) and not(invariant))

  run bugGuardianOutlivesItsEndTest =
    endsTheActor
      .then(bugGuardianOutlivesItsEnd)
      .expect(not(guardianLivenessMatchesTold) and not(contractKept) and not(invariant))
}

// The proof by induction that `quint verify` checks: one step from any state
// that keeps `wellFormed` leads to a state that keeps it, and `invariant` holds
// in both. The start of the machine is one of the first states, so both hold
// after any number of steps.
module actor_liveness_induction {
  import actor_liveness_impl as machine

  // How the place of the actor, its mailbox, the table and `/user` go together.
  pure def placesFit(a: machine::Actor, closed: bool, isTold: bool): bool = and {
    // An actor whose mailbox is open is in the table, and its parent holds it.
    not(a.mailboxClosed) implies (a.inTable and a.heldByParent),
    // A closed mailbox is empty, and no actor goes back to it.
    a.mailboxClosed implies (not(a.queued) and a.at != machine::Parked),
    Set(machine::Told, machine::Over).contains(a.at) implies a.mailboxClosed,
    // An actor stays in the table after its mailbox has closed only while the
    // others are told. One whose start was given up has left it, and its parent, before.
    a.mailboxClosed implies (a.inTable == (a.at == machine::Told and not(a.givenUp))),
    a.at == machine::Told implies (a.heldByParent or a.givenUp),
    a.givenUp implies (a.mailboxClosed and not(a.heldByParent)),
    // `/user` ends after the actor, and nobody is told of a forced end.
    closed implies a.mailboxClosed,
    isTold implies closed,
  }

  // What an asker has heard who was never told anything wrong.
  pure def heard(live: bool): {
    saidEnded: bool, endedWhileItCanAct: bool, liveWhenOver: bool, endTakenBack: bool
  } =
    { saidEnded: not(live), endedWhileItCanAct: false, liveWhenOver: false, endTakenBack: false }

  val wellFormed = and {
    placesFit(machine::actor, machine::guardianClosed, machine::guardianTold),
    machine::actor.live == machine::isLive(machine::actor),
    machine::actor.found == machine::actor.heldByParent,
    machine::guardianLive == not(machine::guardianClosed),
    machine::seen.actor == heard(machine::actor.live),
    machine::seen.guardian == heard(machine::guardianLive),
  }

  // Every state that keeps `wellFormed`. The answers follow from the rest.
  action anywhere = {
    nondet at = Set(
      machine::Parked, machine::Between, machine::Taken, machine::Message, machine::Hook, machine::PreRestart,
      machine::Restarting, machine::PostRestart, machine::Stopped, machine::Told, machine::Over
    ).oneOf()
    nondet queued = Bool.oneOf()
    nondet stopping = Bool.oneOf()
    nondet restarting = Bool.oneOf()
    nondet mailboxClosed = Bool.oneOf()
    nondet givenUp = Bool.oneOf()
    nondet inTable = Bool.oneOf()
    nondet heldByParent = Bool.oneOf()
    nondet closed = Bool.oneOf()
    nondet isTold = Bool.oneOf()
    val chosen = {
      at: at, queued: queued, stopping: stopping, restarting: restarting, mailboxClosed: mailboxClosed,
      givenUp: givenUp, inTable: inTable, heldByParent: heldByParent, live: false, found: heldByParent,
    }
    val live = machine::isLive(chosen)
    all {
      placesFit(chosen, closed, isTold),
      machine::actor' = { ...chosen, live: live },
      machine::guardianClosed' = closed,
      machine::guardianTold' = isTold,
      machine::guardianLive' = not(closed),
      machine::seen' = { actor: heard(live), guardian: heard(not(closed)) },
    }
  }

  action init = any { machine::init, anywhere }
  action step = machine::step

  val inductive = and { machine::contractKept, machine::invariant, wellFormed }
}
