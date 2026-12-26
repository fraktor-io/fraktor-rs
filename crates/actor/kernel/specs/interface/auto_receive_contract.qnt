// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What a cell does with a message that it receives itself or that takes the
// place of another, and which message is the current one meanwhile (#2413).
//
// One actor has a receive timeout, a stash and a timer, and watches a target
// that has stopped, so each watch brings a notice. An action gives the actor
// messages when it has none, and `turn` handles one of them. `steps` is what can
// be seen of that one: the timeout cancelled and scheduled, the Debug event of
// `pekko.actor.debug.autoreceive`, what `receive` and `pre_restart` get, the
// answer to an `Identify`, the decision of the parent on a failure, and
// `post_stop`. The parent runs on the thread that tells it of the failure.
//
// Each function names its method in Pekko v2.0.0,
// actor/src/main/scala/org/apache/pekko/actor:
// - processNext: ../dispatch/Mailbox.scala:283-290. The answer of the parent is
//   a system message, so the actor restarts or stops after `invoke` and before
//   the next message.
// - invoke: ActorCell.scala:568-585. The timeout looks at the message that
//   arrived, before and after (dungeon/ReceiveTimeout.scala:50-54, 88-93). The
//   parent is told of a failure in the `catch`
//   (dungeon/FaultHandling.scala:215-245), before the `finally` schedules the
//   timeout.
// - autoReceive: ActorCell.scala:587-601.
// - aroundReceive: Timers.scala:51-66. An ordinary message of a timer becomes
//   the current one. An auto-received one does not: only its log names the
//   actor itself as the sender.
// - receivedTerminated: dungeon/DeathWatch.scala:82-94. The message of a
//   `watchWith` becomes the current one, and goes to `receive` whatever it is.
// - receiveMessage: ActorCell.scala:609, with the sender of the current message
//   (:615-619), which is also what `stash()` puts aside (Stash.scala:181-189).
// - unstash: Stash.scala:226-270. A `Terminated` waits for the actor again.
// - restart: dungeon/FaultHandling.scala:92-118. The timer ends
//   (Timers.scala:41-44), and the stash returns to the mailbox as in the
//   `preRestart` of `Stash` (Stash.scala:88-91). The actor's own part of
//   `preRestart` gets the current message.
//
// The model is simpler than Pekko in two places: an `unwatch` before the notice
// arrives leaves no notice, and a cancelled timer has ended. It leaves out a
// `watchWith` that brings an `Identify`, which Pekko takes: the message of
// `watch_with` needs a `PartialEq`, and an `Identify` has none (#2604,
// docs/pekko-differences/2604-watch-with-equality.yaml). It leaves three more
// cases to the tests in tests/auto_receive: a `watchWith` that brings a
// `Terminated`, an ordinary message that leaves the timeout alone, and the
// timers of an FSM (FSM.scala:141-145).
module auto_receive {
  // A timer brings its message in an envelope: `Tick`, or `QuietTick` for one
  // that leaves the receive timeout alone.
  type Message = Ordinary | Kill | PoisonPill | Identify | Terminated | Tick | QuietTick
  type Ref = Asker | Target | Actor | DeadLetters
  type Envelope = { message: Message, sender: Ref }
  type Slot = Empty | Holds(Message)
  type Reaction = Takes | Stashes | Fails
  type Life = Running | Failed | Stopping | Stopped
  type Step =
    | Cancel
    | Log(Envelope)
    | Receive(Envelope)
    | Answer(Ref)
    | Decide
    | Schedule
    | PreRestart(Envelope)
    | PostStop

  type Cell = {
    // The supervisor restarts the actor when it fails, and stops it otherwise.
    restarts: bool,
    life: Life,
    mailbox: List[Envelope],
    // The notice that waits for the actor: a `Terminated`, or the message of
    // the watch (`terminatedQueued`).
    notice: Slot,
    // What the timer brings, while it runs.
    timer: Slot,
    stash: List[Envelope],
    // `currentMessage`.
    current: Envelope,
    // What `receive` does with the message of this turn.
    reaction: Reaction,
    // What is seen of the message that was handled last.
    steps: List[Step],
  }

  var cell: Cell

  pure def fresh(restarts: bool): Cell = {
    restarts: restarts, life: Running, mailbox: [], notice: Empty, timer: Empty, stash: [],
    current: { message: Ordinary, sender: DeadLetters }, reaction: Takes, steps: [],
  }

  pure def note(c: Cell, step: Step): Cell = { ...c, steps: c.steps.append(step) }

  pure def receiveMessage(c: Cell, message: Message): Cell = {
    val seen = note(c, Receive({ message: message, sender: c.current.sender }))
    match c.reaction {
      | Takes => seen
      | Stashes => { ...seen, stash: c.stash.append(c.current) }
      | Fails => { ...seen, life: Failed }
    }
  }

  pure def receivedTerminated(c: Cell): Cell = match c.notice {
    | Empty => c
    | Holds(message) => {
        val taken = { ...c, notice: Empty }
        if (message == Terminated) receiveMessage(taken, Terminated)
        else receiveMessage({ ...taken, current: { ...c.current, message: message } }, message)
      }
  }

  pure def isAutoReceived(message: Message): bool =
    message == Kill or message == PoisonPill or message == Identify or message == Terminated

  // The log shows `sender`. The answer goes to the sender of the current message.
  pure def autoReceive(c: Cell, message: Message, sender: Ref): Cell = {
    val logged = note(c, Log({ message: message, sender: sender }))
    if (message == Terminated) receivedTerminated(logged)
    else if (message == Kill) { ...logged, life: Failed }
    else if (message == PoisonPill) { ...logged, life: Stopping }
    else note(logged, Answer(c.current.sender))
  }

  pure def aroundReceive(c: Cell, message: Message): Cell =
    if (message != Tick and message != QuietTick) receiveMessage(c, message)
    else match c.timer {
      | Empty => c
      | Holds(brought) => {
          val opened = { ...c, timer: Empty }
          if (isAutoReceived(brought)) autoReceive(opened, brought, Actor)
          else receiveMessage({ ...opened, current: { ...c.current, message: brought } }, brought)
        }
    }

  pure def invoke(c: Cell, envelope: Envelope): Cell = {
    val quiet = envelope.message == Identify or envelope.message == QuietTick
    val arrived = { ...c, current: envelope }
    val begun = if (quiet) arrived else note(arrived, Cancel)
    val handled =
      if (isAutoReceived(envelope.message)) autoReceive(begun, envelope.message, envelope.sender)
      else aroundReceive(begun, envelope.message)
    val told = if (handled.life == Failed) note(handled, Decide) else handled
    if (quiet) told else note(told, Schedule)
  }

  // A notice that waits already is not replaced.
  pure def unstash(c: Cell): Cell = {
    val again = c.stash.select(envelope => envelope.message == Terminated).length() > 0
    { ...c, mailbox: c.stash.concat(c.mailbox), stash: [],
      notice: if (again and c.notice == Empty) Holds(Terminated) else c.notice }
  }

  // The new instance sets its receive timeout.
  pure def restart(c: Cell): Cell = {
    val told = note(unstash(c), PreRestart(c.current))
    { ...note(note(told, Cancel), Schedule), life: Running, timer: Empty }
  }

  pure def stop(c: Cell): Cell =
    { ...note(note(c, Cancel), PostStop), life: Stopped, mailbox: [], stash: [] }

  pure def processNext(c: Cell): Cell = {
    val handled = invoke({ ...c, mailbox: c.mailbox.tail(), steps: [] }, c.mailbox.head())
    if (handled.life == Running) handled
    else if (handled.life == Failed and c.restarts) restart(handled)
    else stop(handled)
  }

  action initWith(restarts: bool): bool = cell' = fresh(restarts)

  action init = { nondet restarts = Bool.oneOf() initWith(restarts) }

  action turnWith(reaction: Reaction): bool = all {
    cell.mailbox.length() > 0,
    reaction == Stashes implies cell.stash.length() < 2,
    cell' = processNext({ ...cell, reaction: reaction }),
  }

  action turn = { nondet reaction = Set(Takes, Stashes, Fails).oneOf() turnWith(reaction) }

  // An actor without a message gets those that `given` holds.
  action gives(given: Cell): bool = all {
    cell.life == Running,
    cell.mailbox.length() == 0,
    cell' = { ...given, steps: [] },
  }

  action tellWith(message: Message): bool = gives({ ...cell, mailbox: [{ message: message, sender: Asker }] })

  action tell = { nondet message = Set(Ordinary, Kill, PoisonPill, Identify).oneOf() tellWith(message) }

  // The actor watches the target, with `notice` for its end. It may unwatch the
  // target before it handles the notice.
  action watchWith(notice: Message, unwatches: bool): bool = {
    val waiting = if (unwatches) Empty else Holds(notice)
    gives({ ...cell, notice: waiting, mailbox: [{ message: Terminated, sender: Target }] })
  }

  action watch = {
    nondet notice = Set(Terminated, Ordinary, Kill, PoisonPill).oneOf()
    nondet unwatches = Bool.oneOf()
    watchWith(notice, unwatches)
  }

  // The timer brings `message`, unless the actor cancels it before it handles
  // the tick. The notice of a watch may wait behind the tick.
  action tickWith(message: Message, cancels: bool, waiting: Slot): bool = {
    val tick = { message: if (message == Identify) QuietTick else Tick, sender: DeadLetters }
    val behind = if (waiting == Empty) [] else [{ message: Terminated, sender: Target }]
    val timer = if (cancels) Empty else Holds(message)
    gives({ ...cell, timer: timer, notice: waiting, mailbox: [tick].concat(behind) })
  }

  action tick = {
    nondet message = Set(Ordinary, Kill, PoisonPill, Identify, Terminated).oneOf()
    nondet cancels = Bool.oneOf()
    nondet waiting = Set(Empty, Holds(Terminated), Holds(Ordinary), Holds(Kill)).oneOf()
    tickWith(message, cancels, waiting)
  }

  action unstashAll = all { cell.stash.length() > 0, gives(unstash(cell)) }

  // Another actor takes the place of one that has stopped.
  action renew = all {
    cell.life == Stopped,
    nondet restarts = Bool.oneOf()
    cell' = fresh(restarts),
  }

  action step = any { tell, watch, tick, unstashAll, turn, renew }

  // A turn ends with an actor that runs or has stopped. One without a message
  // has no notice left.
  val atRest = cell.life == Stopped
    or (cell.life == Running and (cell.mailbox.length() == 0 implies cell.notice == Empty))

  pure def isLogOf(step: Step, message: Message): bool = match step {
    | Log(envelope) => envelope.message == message
    | _ => false
  }

  pure def isReceive(step: Step): bool = match step {
    | Receive(_) => true
    | _ => false
  }

  // The timeout is cancelled before anything else is seen of a message, but for
  // an `Identify`, and each `Terminated` and the messages that take its place
  // are logged before `receive` gets them.
  val cancelledFirst = cell.steps.indices().forall(i => match cell.steps[i] {
    | Log(envelope) => envelope.message == Identify or (i > 0 and cell.steps[i - 1] == Cancel)
    | Receive(envelope) => i > 0 and (isLogOf(cell.steps[i - 1], Terminated)
        or (cell.steps[i - 1] == Cancel and not(isAutoReceived(envelope.message))))
    | _ => true
  })

  // Only the log names the actor itself as the sender of what a timer brought.
  val neverItsOwnSender = cell.steps.indices().forall(i => match cell.steps[i] {
    | Receive(envelope) => envelope.sender != Actor
    | PreRestart(envelope) => envelope.sender != Actor
    | Answer(ref) => ref != Actor
    | _ => true
  })

  // The parent decides on a `Kill` that the cell logged and on a failure of
  // `receive`, before the timeout is scheduled again.
  val decidedFirst = cell.steps.indices().forall(i => match cell.steps[i] {
    | Decide => i > 0 and (isLogOf(cell.steps[i - 1], Kill) or isReceive(cell.steps[i - 1]))
        and i + 1 < cell.steps.length() and cell.steps[i + 1] == Schedule
    | _ => true
  })

  // The actor restarts after a decision, and ends after one or for a
  // `PoisonPill` that the cell logged, but not for what `receive` got.
  val endsAsAsked = cell.steps.indices().forall(i => match cell.steps[i] {
    | PreRestart(_) => i > 1 and cell.steps[i - 2] == Decide
    | PostStop => i > 2 and (cell.steps[i - 3] == Decide or isLogOf(cell.steps[i - 3], PoisonPill))
    | _ => true
  })

  val invariant = and { atRest, cancelledFirst, neverItsOwnSender, decidedFirst, endsAsAsked }

  // The runs show what Apache Pekko 2.0.0 did in the same scenes. The scenes of
  // `crates/actor/bundle/tests/auto_receive/auto_receive_test.rs` are the full
  // list.
  pure def from(sender: Ref, message: Message): Envelope = { message: message, sender: sender }

  run watchWithKillIsAMessageTest = initWith(false)
    .then(watchWith(Kill, false)).then(turnWith(Stashes))
    .expect(cell.steps == [Cancel, Log(from(Target, Terminated)), Receive(from(Target, Kill)), Schedule])
    .then(unstashAll).then(turnWith(Takes))
    .expect(cell.steps == [Cancel, Log(from(Target, Kill)), Decide, Schedule, Cancel, PostStop])

  run terminatedOfATimerNeedsANoticeTest = initWith(false)
    .then(tickWith(Terminated, false, Empty)).then(turnWith(Takes))
    .expect(cell.steps == [Cancel, Log(from(Actor, Terminated)), Schedule])

  run terminatedOfATimerIsStashedAsATickTest = initWith(false)
    .then(tickWith(Terminated, false, Holds(Terminated))).then(turnWith(Stashes))
    .expect(cell.steps == [
      Cancel, Log(from(Actor, Terminated)), Receive(from(DeadLetters, Terminated)), Schedule,
    ])
    .then(turnWith(Takes))
    .expect(cell.steps == [Cancel, Log(from(Target, Terminated)), Schedule])
    .then(unstashAll).then(turnWith(Takes))
    .expect(cell.steps == [Cancel, Schedule])

  run identifyOfATimerAnswersTheDeadLettersTest = initWith(false)
    .then(tickWith(Identify, false, Empty)).then(turnWith(Takes))
    .expect(cell.steps == [Log(from(Actor, Identify)), Answer(DeadLetters)])

  run killOfATimerRestartsWithTheTickTest = initWith(true)
    .then(tickWith(Kill, false, Empty)).then(turnWith(Takes))
    .expect(cell.steps == [
      Cancel, Log(from(Actor, Kill)), Decide, Schedule, PreRestart(from(DeadLetters, Tick)), Cancel, Schedule,
    ])

  run theParentDecidesBeforeTheTimeoutIsScheduledTest = initWith(false)
    .then(tellWith(Ordinary)).then(turnWith(Fails))
    .expect(cell.steps == [Cancel, Receive(from(Asker, Ordinary)), Decide, Schedule, Cancel, PostStop])
}
