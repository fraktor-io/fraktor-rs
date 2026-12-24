// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How a function reference watches a target that may end at the same time
// (#2520). A step is one section of a lock, one message that is sent, or what a
// target handles in one go. Other threads come in between any two of them.
//
// Pekko v2.0.0:
//
// - `FunctionRef.watch` adds the target to the reference's own `watching` in one
//   section and then sends it `Watch`. `unwatch` takes it out and sends `Unwatch`
//   (`ActorRef.scala:1038-1062`). Neither asks whether the target lives.
// - The target alone decides, with its own table. A function reference handles
//   both messages at once, in the section of that table (966-1026). An actor
//   handles them in its run, in the order they were sent
//   (`dungeon/DeathWatch.scala:183-216`, `dispatch/Mailbox.scala:262-272`).
// - The end of the target takes that table and tells everybody in it
//   (`ActorRef.scala:899-927`, `dungeon/DeathWatch.scala:134-164`). Whatever is
//   still in the queue of an actor then goes to the mailbox of the dead letters
//   (`dispatch/Mailbox.scala:354-368`), as does whatever is sent later. That
//   mailbox answers a `Watch` and drops an `Unwatch` (`ActorRef.scala:717-724`,
//   665-671).
// - The reference hands every notice on and keeps the target in `watching`
//   until `unwatch` (879-880, 1032-1037).
// - A reference that stops takes its whole `watching` and sends each of them
//   `Unwatch`. Its function hears of nothing any more (899-927, 958-964).
//
// Deliberate differences:
//
// - In Pekko each reference has a lock for its two sets. Here one table holds the
//   `watching` of all function references of a system (`function_watching`), and
//   another one holds who watches them (`non_cell_watched_by`). Both are behind the
//   lock of the actor table (`docs/pekko-differences/2440-actor-table-per-system.yaml`).
//
// The owner of the reference makes one call after the other. The model leaves out
// an actor that waits for its children before it ends. Until then such an actor
// handles `Watch` and `Unwatch` as before. It also leaves out a reference that
// watches itself, which changes no table (985-988, 1019-1022).
module function_ref_watch {
  // What the owner of the reference does.
  type Call = Watch | Unwatch | Stop

  // What a target is sent: `Watch`, `Unwatch` and `Terminate`.
  type Message = AddWatcher | RemWatcher | Terminate

  // Whether the reference is in the table of the target, whether the target has
  // ended, and how many notices it has yet to send.
  type Target = { listed: bool, ended: bool, owes: int }

  // Whether the target is a function reference, which handles a message where it
  // is sent. An actor handles it in its next run.
  var isReference: bool
  // Whether the target lives in another system. The replay reads it. Nothing
  // else depends on it.
  var isElsewhere: bool
  // What the owner has still to do. The first call has sent nothing yet, and
  // `isNoted` says whether its section of the reference's own table is over.
  var calls: List[Call]
  var isNoted: bool
  var isLive: bool
  // Whether the target is in the reference's own table.
  var watching: bool
  var target: Target
  // What waits in the mailbox of an actor.
  var queue: List[Message]
  // Whether the actor has been asked to end.
  var isAsked: bool
  // How many notices the function of the reference got, how many of them before
  // the last watch or the stop, and how many `Watch` were sent.
  var notices: int
  var before: int
  var watches: int
  // Whether the last `Unwatch` left before anything asked the target to end.
  var isOffInTime: bool

  action initWith(program: List[Call], reference: bool, elsewhere: bool): bool = all {
    isReference' = reference,
    isElsewhere' = elsewhere,
    calls' = program,
    isNoted' = false,
    isLive' = true,
    watching' = false,
    target' = { listed: false, ended: false, owes: 0 },
    queue' = [],
    isAsked' = false,
    notices' = 0,
    before' = 0,
    watches' = 0,
    isOffInTime' = false,
  }

  action init = {
    nondet program = Set([Watch], [Watch, Unwatch], [Watch, Stop], [Watch, Unwatch, Watch]).oneOf()
    nondet reference = Set(true, false).oneOf()
    nondet elsewhere = Set(true, false).oneOf()
    initWith(program, reference, elsewhere)
  }

  // How a target handles `message`. One that has ended answers a `Watch`.
  pure def handle(state: Target, message: Message): Target = match message {
    | AddWatcher => if (state.ended) state.with("owes", state.owes + 1) else state.with("listed", true)
    | RemWatcher => if (state.ended) state else state.with("listed", false)
    | Terminate => state.with("ended", true)
  }

  // The end takes the table, for the target to tell.
  pure def takeTable(state: Target): Target =
    if (state.ended and state.listed) state.with("owes", state.owes + 1).with("listed", false) else state

  // The section of the reference's own table: `function_ref_watch_here`,
  // `function_ref_unwatch_here`, and `stop_function_ref` for a stop.
  action note = {
    val call = calls.head()
    all {
      calls != [],
      not(isNoted),
      isNoted' = true,
      isLive' = (isLive and call != Stop),
      watching' = (call == Watch),
      before' = if (call == Unwatch) before else notices,
      isReference' = isReference,
      isElsewhere' = isElsewhere,
      calls' = calls,
      target' = target,
      queue' = queue,
      isAsked' = isAsked,
      notices' = notices,
      watches' = watches,
      isOffInTime' = isOffInTime,
    }
  }

  // The message of the call: `ActorRef::send_system_message`.
  action send = {
    val message = if (calls.head() == Watch) AddWatcher else RemWatcher
    val waits = not(isReference) and not(target.ended)
    all {
      isNoted,
      isNoted' = false,
      calls' = calls.tail(),
      queue' = if (waits) queue.append(message) else queue,
      target' = if (waits or target.ended) target else target.handle(message),
      notices' = notices + (if (target.ended and message == AddWatcher and isLive) 1 else 0),
      isOffInTime' = (message == RemWatcher and not(isAsked) and not(target.ended)),
      isReference' = isReference,
      isElsewhere' = isElsewhere,
      isLive' = isLive,
      watching' = watching,
      isAsked' = isAsked,
      before' = before,
      watches' = watches + (if (message == AddWatcher) 1 else 0),
    }
  }

  // `ActorSystem::stop` of an actor.
  action askToEnd = all {
    not(isReference),
    not(isAsked),
    isAsked' = true,
    queue' = queue.append(Terminate),
    isReference' = isReference,
    isElsewhere' = isElsewhere,
    calls' = calls,
    isNoted' = isNoted,
    isLive' = isLive,
    watching' = watching,
    target' = target,
    notices' = notices,
    before' = before,
    watches' = watches,
    isOffInTime' = isOffInTime,
  }

  // An actor runs and handles what waits, until it has closed its mailbox if it
  // was asked to end. A function reference is stopped, and `stop_function_ref`
  // takes its table.
  action runTarget = {
    val messages = if (isReference) [Terminate] else queue
    all {
      not(target.ended),
      messages != [],
      target' = takeTable(messages.foldl(target, (state, message) => state.handle(message))),
      queue' = [],
      isReference' = isReference,
      isElsewhere' = isElsewhere,
      calls' = calls,
      isNoted' = isNoted,
      isLive' = isLive,
      watching' = watching,
      isAsked' = isAsked,
      notices' = notices,
      before' = before,
      watches' = watches,
      isOffInTime' = isOffInTime,
    }
  }

  // The target tells whom it took from its table, and answers what was left in
  // its queue: `DeathWatchNotification`, which `deliver_non_cell_notice` hands
  // on.
  action tell = all {
    target.owes > 0,
    target' = target.with("owes", 0),
    notices' = notices + (if (isLive) target.owes else 0),
    isReference' = isReference,
    isElsewhere' = isElsewhere,
    calls' = calls,
    isNoted' = isNoted,
    isLive' = isLive,
    watching' = watching,
    queue' = queue,
    isAsked' = isAsked,
    before' = before,
    watches' = watches,
    isOffInTime' = isOffInTime,
  }

  val over = calls == [] and queue == [] and target.owes == 0

  action rest = all {
    over,
    target.ended,
    isReference' = isReference,
    isElsewhere' = isElsewhere,
    calls' = calls,
    isNoted' = isNoted,
    isLive' = isLive,
    watching' = watching,
    target' = target,
    queue' = queue,
    isAsked' = isAsked,
    notices' = notices,
    before' = before,
    watches' = watches,
    isOffInTime' = isOffInTime,
  }

  action step = any { note, send, askToEnd, runTarget, tell, rest }

  // Whoever still watches hears of the end, and whoever has stopped does not.
  val hearsOfTheEnd = and {
    over and target.ended and watching and isLive implies notices > before,
    not(isLive) implies notices == before,
  }

  // One watch brings one notice at most, and only of a target that has ended.
  val toldOnce = and {
    notices <= watches,
    notices > 0 implies target.ended,
  }

  // Once the target has got an `Unwatch` in time, it tells nothing.
  val offInTimeIsOff = isOffInTime implies notices == 0

  // The two tables agree when nothing is under way.
  val tablesAgree = over and not(target.ended) implies target.listed == watching

  val invariant = and { hearsOfTheEnd, toldOnce, offInTimeIsOff, tablesAgree }

  // The gap of #2520: the actor ends between the note and the message.
  run targetEndsInsideTheWatchTest = initWith([Watch], false, false)
    .then(note)
    .then(askToEnd)
    .then(runTarget)
    .expect(target.ended and target.owes == 0)
    .then(send)
    .expect(notices == 1 and over and invariant)

  // #2624: a stopped function reference still sends Watch, and the notice goes
  // to dead letters rather than the replaced function.
  run stoppedReferenceWatchesTargetTest = initWith([Stop, Watch], false, false)
    .then(note)
    .then(send)
    .then(note)
    .then(send)
    .then(askToEnd)
    .then(runTarget)
    .then(tell)
    .expect(not(isLive) and notices == 0 and over and invariant)
}
