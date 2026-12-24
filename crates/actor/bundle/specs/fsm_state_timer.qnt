// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// The state timer of a finite state machine (#36, #2486).
//
// A machine has the system's scheduler send it a timeout for the state it is in.
// It holds the reservation of the newest timer itself, together with a
// generation that it raises for each message. No table of the system knows the
// timer. That is the construction of Pekko v2.0.0, whose places are:
// - `FSM.scala:739-741`: `timeoutFuture` and the generation of one instance.
// - `FSM.scala:818-821`: which timeout counts. Its generation alone decides, so
//   the timeout of an instance before can count too.
// - `FSM.scala:849-855`: an ordinary message first cancels the timer, empties
//   `timeoutFuture` and raises the generation. The messages that subscribe and
//   unsubscribe (`834-848`) do none of that.
// - `FSM.scala:901-911`: `scheduleTimeout`. The new reservation takes the place
//   of the one before it, which nobody cancels.
// - `FSM.scala:924-946`: `postStop` and `terminate`, which cancels the newest
//   reservation and leaves it in its place. `isStateTimerActive` (636) stays true.
// - `dispatch/Mailbox.scala:262-267`: an actor handles its system messages, such
//   as a restart and a stop, before everything that waits in the mailbox.
// - `testkit TestFSMRef.scala:66-72`: `setState`, a transition without a message.
//
// Deliberate changes:
// - Time is counted in ticks, and `tick` runs the wheel without running the
//   actor. In Pekko the scheduler's thread does that beside the dispatcher.
// - An ordinary message that makes the machine move is one step. It counts as
//   sent before everything that waits, so the mailbox holds only timeouts.
// - The scheduler sends the timeouts as they come due, and those of one tick in
//   the order in which their timers were armed. So `isBefore` tells the order in
//   the mailbox, and `waiting` is a set.
//
// Left out: which timeout a state selects (`fsm_timing.qnt`), a timeout that the
// scheduler refuses (`test_fsm_ref.qnt`), the message of a named timer, which
// ends the state timer as an ordinary message does (`fsm_timing.qnt`), and a
// switch of the clock (`clock_switch.qnt`, `clock_switch_timer_start.qnt`).
//
// | spec | Rust |
// |---|---|
// | `move` | a message that the state function answers with `FsmState::for_max`, `Fsm::end_state_timer`, `Fsm::arm_state_timer` |
// | `setState` | `Fsm::handle_sync_set_state` |
// | `tick` | a tick of the system's wheel |
// | `receive` | a message that `ActorSystem::run_one` hands to the machine, `StateTimer::counts` |
// | `restart`, `stop` | `SystemMessage::Recreate`, `SystemMessage::Terminate`, `StateTimer::cancel` |
// | `kept` | what `FsmHandle::is_state_timer_active` tells |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a
// timeout in flight is one that waits in the mailbox while its timer ends. A task
// of the wheel only sends a message and does not call back into the machine. A
// reservation holds no value whose drop runs code of the user.
module fsm_state_timer {
  // The timeout that a transition brings is a number of ticks, or none.
  pure val NEVER = -1
  pure val TIMEOUTS = Set(NEVER, 0, 1, 2)

  // `place` counts the timers, and `due` is the tick at which the timeout is sent.
  // The timeout carries the generation, and `owner` is the instance that armed
  // the timer.
  type Timer = { place: int, due: int, owner: int, generation: int }

  type World = {
    // The timeout of the state in which each instance starts.
    first: int,
    now: int,
    armed: int,
    alive: bool,
    // The instance of the machine, its generation, and `timeoutFuture`.
    owner: int,
    generation: int,
    kept: Set[Timer],
    // The timers whose timeout the scheduler has to send, and those whose timeout
    // waits in the mailbox.
    reserved: Set[Timer],
    waiting: Set[Timer],
    // What the last step brought: the timeout that the machine took, whether the
    // state function heard it, and the timeouts that nobody took any more.
    taken: Set[Timer],
    heard: Set[Timer],
    lost: Set[Timer],
    // The timers of this instance that no message has ended, and all that a newer
    // one put out of their place.
    standing: Set[Timer],
    replaced: Set[Timer],
    // This instance has armed a timer since its last message.
    armedSince: bool,
  }

  var world: World

  // The state before a step, without what the step before brought.
  val before: World = { ...world, taken: Set(), heard: Set(), lost: Set() }

  pure def isBefore(a: Timer, b: Timer): bool = a.due < b.due or (a.due == b.due and a.place < b.place)

  // `defect` names the mistake of a broken step.

  // The end of `makeTransition`: has the scheduler send the timeout of the state.
  pure def arms(w: World, timeout: int, defect: str): World = {
    pure val timer = { place: w.armed, due: w.now + timeout, owner: w.owner, generation: w.generation }
    pure val new = if (timeout == NEVER) Set() else Set(timer)
    pure val old = if (timeout == NEVER) Set() else w.kept
    {
      ...w,
      armed: w.armed + 1,
      kept: if (timeout == NEVER) w.kept else new,
      reserved:
        (if (defect == "arming takes back the old") w.reserved.exclude(old) else w.reserved)
          .union(if (timeout > 0) new else Set()),
      waiting: w.waiting.union(if (timeout == 0) new else Set()),
      standing: w.standing.union(new),
      replaced: w.replaced.union(old),
      armedSince: w.armedSince or timeout != NEVER,
    }
  }

  // What an ordinary message does first.
  pure def ended(w: World, defect: str): World = {
    ...w,
    reserved: if (defect == "message keeps the reservation") w.reserved else w.reserved.exclude(w.kept),
    generation: if (defect == "message keeps the generation") w.generation else w.generation + 1,
    kept: Set(),
    standing: Set(),
    armedSince: false,
  }

  // `timeoutFuture.foreach(_.cancel())`. A timeout that was sent already stays
  // where it is.
  pure def terminated(w: World, defect: str): World = {
    ...w,
    reserved: if (defect == "end keeps the reservation") w.reserved else w.reserved.exclude(w.kept),
    kept: if (defect == "end clears the place") Set() else w.kept,
    standing: Set(),
  }

  action initWith(first: int): bool = world' = arms(
    {
      first: first,
      now: 0,
      armed: 0,
      alive: true,
      owner: 1,
      generation: 0,
      kept: Set(),
      reserved: Set(),
      waiting: Set(),
      taken: Set(),
      heard: Set(),
      lost: Set(),
      standing: Set(),
      replaced: Set(),
      armedSince: false,
    },
    first,
    ""
  )

  action init = {
    nondet first = Set(NEVER, 1, 2).oneOf()
    initWith(first)
  }

  action move(timeout: int, defect: str): bool = all {
    world.alive,
    world' = arms(ended(before, defect), timeout, defect),
  }

  action setState(timeout: int, defect: str): bool = all {
    world.alive,
    timeout != NEVER,
    world' = arms(before, timeout, defect),
  }

  action tick = {
    val now = world.now + 1
    val due = world.reserved.filter(timer => timer.due == now)
    world' = {
      ...before,
      now: now,
      reserved: world.reserved.exclude(due),
      waiting: if (world.alive) world.waiting.union(due) else Set(),
      lost: if (world.alive) Set() else due,
    }
  }

  // The machine takes the timeout that has waited longest. If it counts, the
  // state function answers it with a transition.
  action receive(answer: int, defect: str): bool = all {
    world.alive,
    nondet timer = world.waiting.filter(a => world.waiting.forall(b => a == b or isBefore(a, b))).oneOf()
    val counts = or {
      timer.generation == world.generation and (timer.owner == world.owner or defect != "looks at the owner"),
      defect == "ignores the generation",
    }
    world' = arms(
      {
        ...before,
        waiting: world.waiting.exclude(Set(timer)),
        taken: Set(timer),
        heard: if (counts) Set(timer) else Set(),
        kept: if (counts and defect == "timeout clears the place") Set() else world.kept,
      },
      if (counts) answer else NEVER,
      defect
    )
  }

  action restart(defect: str): bool = all {
    world.alive,
    world' = arms(
      { ...terminated(before, defect), owner: world.owner + 1, generation: 0, kept: Set(), armedSince: false },
      world.first,
      defect
    ),
  }

  action stop(defect: str): bool = all {
    world.alive,
    world' = { ...terminated(before, defect), alive: false, waiting: Set(), lost: world.waiting },
  }

  // After a stop only time passes, so it comes seldom.
  action stepWith(defect: str): bool = {
    nondet ending = 1.to(8).oneOf()
    nondet timeout = TIMEOUTS.oneOf()
    any {
      move(timeout, defect),
      setState(timeout, defect),
      tick,
      receive(timeout, defect),
      restart(defect),
      all { ending == 1, stop(defect) },
    }
  }

  action step = stepWith("")

  // Without ordinary messages the generation stays zero. So the timeouts that an
  // instance leaves in the mailbox count for the next one, which the step above
  // seldom brings about.
  action restartStepWith(defect: str): bool = {
    nondet timeout = TIMEOUTS.oneOf()
    any {
      setState(timeout, defect),
      tick,
      receive(timeout, defect),
      restart(defect),
    }
  }

  action restartStep = restartStepWith("")

  // The state function hears the timeout of the state its machine is in, and
  // never the one of a state that this instance has left.
  val onlyTimeoutsOfThisStateAreHeard =
    world.taken.forall(timer =>
      timer.owner == world.owner implies (world.heard.contains(timer) iff world.standing.contains(timer)))
  // For the timeout of an instance before, only the generation counts.
  val theGenerationDecidesAcrossARestart =
    world.taken.forall(timer =>
      timer.owner != world.owner implies (world.heard.contains(timer) iff timer.generation == world.generation))
  // What the scheduler still has to send is wanted, or nobody can take it back.
  val nothingIsReservedInVain =
    world.reserved.forall(timer => world.standing.contains(timer) or world.replaced.contains(timer))
  // A newer timer does not end the one before it.
  val standingTimersStayReserved =
    world.standing.forall(timer => timer.due > world.now implies world.reserved.contains(timer))
  // `isStateTimerActive` holds from the first timer to the next message. The
  // timeout does not end it, and neither does the end of the machine.
  val theTimerIsActiveUntilTheNextMessage = (world.kept != Set()) == world.armedSince

  val invariant = and {
    onlyTimeoutsOfThisStateAreHeard,
    theGenerationDecidesAcrossARestart,
    nothingIsReservedInVain,
    standingTimersStayReserved,
    theTimerIsActiveUntilTheNextMessage,
  }

  // Witnesses: each must be reachable.
  val sawTimeoutHeard = world.heard != Set()
  val sawTimeoutOfALeftState =
    world.taken.exists(timer => timer.owner == world.owner and not(world.heard.contains(timer)))
  val sawTimeoutOfTheInstanceBeforeHeard = world.heard.exists(timer => timer.owner != world.owner)
  val sawTimeoutOfTheInstanceBeforeDropped =
    world.taken.exists(timer => timer.owner != world.owner and not(world.heard.contains(timer)))
  val sawTwoTimersRun = world.standing.intersect(world.reserved).size() > 1
  val sawReplacedTimerOutliveTheMachine = not(world.alive) and world.reserved != Set()
  val sawActiveTimerOfAStoppedMachine = not(world.alive) and world.kept != Set()

  run aStateTimeoutIsHeardOnceTest =
    initWith(NEVER)
      .then(move(1, ""))
      .then(tick)
      .then(receive(NEVER, ""))
      .expect(world.heard.size() == 1 and world.reserved == Set() and world.kept == world.heard and invariant)

  // FSMTimingSpec, "cancel a StateTimeout when actor is stopped" and the message
  // that comes first.
  run aMessageEndsTheTimerTest =
    initWith(2)
      .then(move(NEVER, ""))
      .expect(world.reserved == Set() and world.kept == Set() and invariant)
      .then(2.reps(_ => tick))
      .expect(world.waiting == Set())

  run aMessageSilencesAWaitingTimeoutTest =
    initWith(1)
      .then(tick)
      .then(move(1, ""))
      .then(receive(NEVER, ""))
      .expect(world.heard == Set() and world.reserved.size() == 1 and invariant)

  // `setState` puts a second timer beside the first. Both timeouts are heard.
  run aStateSetFromOutsideKeepsTheTimerBeforeTest =
    initWith(2)
      .then(setState(1, ""))
      .expect(world.reserved.size() == 2)
      .then(tick)
      .then(receive(NEVER, ""))
      .expect(world.heard == world.kept and invariant)
      .then(tick)
      .then(receive(NEVER, ""))
      .expect(world.heard == world.replaced and invariant)

  // The new instance has armed its own timer when it hears the timeout of the
  // instance before. Its answer arms another one beside it.
  action restartsBeforeATimeout(defect: str): bool =
    initWith(1)
      .then(tick)
      .then(restart(defect))
      .then(receive(2, defect))

  run aTimeoutOfTheInstanceBeforeCountsTest =
    restartsBeforeATimeout("")
      .expect(sawTimeoutOfTheInstanceBeforeHeard and world.reserved.size() == 2 and invariant)

  run aStopCancelsOnlyTheNewestTimerTest =
    initWith(1)
      .then(setState(2, ""))
      .then(stop(""))
      .expect(world.kept != Set() and world.reserved == world.replaced and invariant)
      .then(tick)
      .expect(world.lost == world.replaced and invariant)

  // Negative controls.

  action stepBugIgnoresTheGeneration = stepWith("ignores the generation")
  run bugIgnoresTheGenerationTest =
    initWith(1)
      .then(tick)
      .then(move(NEVER, "ignores the generation"))
      .then(receive(NEVER, "ignores the generation"))
      .expect(not(onlyTimeoutsOfThisStateAreHeard))

  action stepBugLooksAtTheOwner = restartStepWith("looks at the owner")
  run bugLooksAtTheOwnerTest =
    restartsBeforeATimeout("looks at the owner").expect(not(theGenerationDecidesAcrossARestart))

  action stepBugMessageKeepsTheGeneration = stepWith("message keeps the generation")
  run bugMessageKeepsTheGenerationTest =
    initWith(1)
      .then(tick)
      .then(move(NEVER, "message keeps the generation"))
      .then(receive(NEVER, "message keeps the generation"))
      .expect(not(onlyTimeoutsOfThisStateAreHeard))

  action stepBugMessageKeepsTheReservation = stepWith("message keeps the reservation")
  run bugMessageKeepsTheReservationTest =
    initWith(1).then(move(NEVER, "message keeps the reservation")).expect(not(nothingIsReservedInVain))

  action stepBugEndKeepsTheReservation = stepWith("end keeps the reservation")
  run bugEndKeepsTheReservationTest =
    initWith(1).then(stop("end keeps the reservation")).expect(not(nothingIsReservedInVain))

  action stepBugArmingTakesBackTheOld = restartStepWith("arming takes back the old")
  run bugArmingTakesBackTheOldTest =
    initWith(2).then(setState(1, "arming takes back the old")).expect(not(standingTimersStayReserved))

  action stepBugTimeoutClearsThePlace = stepWith("timeout clears the place")
  run bugTimeoutClearsThePlaceTest =
    initWith(1)
      .then(tick)
      .then(receive(NEVER, "timeout clears the place"))
      .expect(not(theTimerIsActiveUntilTheNextMessage))

  action stepBugEndClearsThePlace = stepWith("end clears the place")
  run bugEndClearsThePlaceTest =
    initWith(1).then(stop("end clears the place")).expect(not(theTimerIsActiveUntilTheNextMessage))
}
