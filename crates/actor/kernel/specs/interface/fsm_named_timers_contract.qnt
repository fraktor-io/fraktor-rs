// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// The named timers of a finite state machine (#36, #2486).
//
// A machine has the system's scheduler send it a message for each timer. It
// holds the reservation itself, under the name of the timer, together with the
// timer's generation. No table of the system knows the timers. That is the
// construction of Pekko v2.0.0, whose places are:
// - `FSM.scala:134-157`: `Timer`, its `schedule` and its `cancel`. A message the
//   cell of an actor takes itself (`AutoReceivedMessage`) is sent as it is, and
//   every other one inside the `Timer` (141-145).
// - `FSM.scala:596-625`: `startTimer`, `cancelTimer` and `isTimerActive`.
// - `FSM.scala:746-747`: the table and the generations of one instance.
// - `FSM.scala:822-833`: which message of a timer still counts.
// - `FSM.scala:924-946`: `postStop` and `terminate`, which cancels every timer.
// - `LightArrayRevolverScheduler.scala:223-253`: a task without a delay runs in
//   the call, and a zero period or a delay that is too long is refused.
// - `dispatch/Mailbox.scala:262-267`: an actor handles its system messages, such
//   as a restart, before everything that waits in the mailbox.
//
// Deliberate changes:
// - Time is counted in ticks, and `tick` runs the wheel without running the
//   actor. In Pekko the scheduler's thread does that beside the dispatcher.
// - A start, a cancel or a stop is one step, in which the state function
//   handles the message that asks for it. The message counts as sent before
//   everything that waits, so the mailbox holds only the messages of timers.
// - The scheduler sends the messages as they come due, and those of one tick in
//   the order in which they were reserved. So `isBefore` tells the order in the
//   mailbox, and `waiting` is a set.
//
// Left out: the state timeout (`fsm_timing.qnt`), the cadence of a repeating
// timer that comes late (`fsm_timer_cadence.qnt`), the timers of a constructor
// (`fsm_construction.qnt`, `fsm_failed_initialize_timers.qnt`), and a system
// without a clock.
//
// | spec | Rust |
// |---|---|
// | `start`, `refuse` | the starters of `FsmView`, `NamedTimers::start` |
// | `cancel` | `FsmView::cancel_timer`, `NamedTimers::cancel` |
// | `tick` | a tick of the system's wheel |
// | `receive` | a message that `ActorSystem::run_one` hands to the machine, `NamedTimers::accept` |
// | `restart`, `stop` | `SystemMessage::Recreate`, `FsmState::stop`, `NamedTimers::cancel_all` |
// | `table` | the names for which `FsmView::is_timer_active` is true |
// | `reserved`, `waiting` | the messages of timers that still exist |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a
// message in flight is one that waits in the mailbox while its timer ends. The
// scheduler drops the message of a cancelled timer in the cancel, which the
// replay sees. A task of the wheel only sends a message and does not call back
// into the machine.
module fsm_named_timers {
  // `id` numbers the calls that ask for a timer. The state function handles an
  // "event". The cell of the actor takes the other messages. It answers a
  // "question" (`Identify`) and ends the actor for a "pill" (`PoisonPill`).
  // `every` is the period, or zero for a timer that fires once.
  type Timer = { id: int, owner: int, name: str, generation: int, carries: str, every: int }
  // A message of a timer, reserved in the tick `since` and sent in the tick `due`.
  type Message = { timer: Timer, since: int, due: int }

  type World = {
    now: int,
    asked: int,
    alive: bool,
    // The instance of the machine, its latest generation, and its table, which
    // has one timer for a name.
    owner: int,
    generation: int,
    table: Set[Timer],
    // What the scheduler has to send, and what waits in the mailbox.
    reserved: Set[Message],
    waiting: Set[Message],
    // What the last step brought: the message of a timer that the actor took
    // and whether the timer stood then, the timers whose event the state
    // function handled, and those whose question the cell answered.
    taken: Set[{ timer: Timer, stood: bool }],
    heard: Set[int],
    answered: Set[int],
    // The timers that were started and that nothing has ended yet. One is `cut`
    // when it has lost its reservation to a refused start of the same name.
    standing: Set[{ timer: Timer, cut: bool }],
  }

  pure val NAMES = Set("a", "b")
  pure val CARRIED = Set("event", "question")
  // Both ways of repeating are one here, because every tick comes on time.
  pure val WAYS = Set("single", "fixedDelay", "fixedRate")

  var world: World

  action init = world' = {
    now: 0,
    asked: 0,
    alive: true,
    owner: 1,
    generation: 0,
    table: Set(),
    reserved: Set(),
    waiting: Set(),
    taken: Set(),
    heard: Set(),
    answered: Set(),
    standing: Set(),
  }

  // The state before a step, without what the step before brought.
  val before: World = { ...world, taken: Set(), heard: Set(), answered: Set() }

  // Messages that were reserved in the same tick and are due in the same tick go
  // in the order of their timers. A repeating timer is older than one that starts
  // in the tick, and two that repeat together keep their order.
  pure def isBefore(a: Message, b: Message): bool = or {
    a.due < b.due,
    a.due == b.due and a.since < b.since,
    a.due == b.due and a.since == b.since and a.timer.id < b.timer.id,
  }

  // `Cancellable.cancel`. A message that was sent already stays where it is.
  pure def cancelled(reserved: Set[Message], timers: Set[Timer]): Set[Message] =
    reserved.filter(message => not(timers.exists(timer => timer.id == message.timer.id)))

  // `defect` names the mistake of a broken step.

  // `startTimer`: cancels the timer of this name, has the scheduler send the
  // message, and puts the new timer in the table.
  action start(name: str, way: str, ticks: int, carries: str, defect: str): bool = {
    val old = world.table.filter(timer => timer.name == name)
    val otherNames = world.table.filter(timer => timer.name != name)
    val timer = {
      id: world.asked + 1,
      owner: world.owner,
      name: name,
      generation: world.generation + 1,
      carries: carries,
      every: if (way == "single") 0 else ticks,
    }
    val message = Set({ timer: timer, since: world.now, due: world.now + ticks })
    val freed = if (defect == "start keeps the old") world.reserved else cancelled(world.reserved, old)
    all {
      world.alive,
      way == "single" or ticks > 0,
      world' = {
        ...before,
        asked: world.asked + 1,
        generation: world.generation + 1,
        table: otherNames.union(Set(timer)),
        reserved: if (ticks > 0) freed.union(message) else freed,
        waiting: if (ticks > 0) world.waiting else world.waiting.union(message),
        standing: world.standing.filter(started => started.timer.name != name).union(Set({ timer: timer, cut: false })),
      },
    }
  }

  // The scheduler throws in the middle of `startTimer`. The old timer is
  // cancelled by then, the generation is used up, and the table is as it was.
  // So a message the old timer sent before still counts.
  action refuse(name: str, reason: str, defect: str): bool = {
    val old = world.table.filter(timer => timer.name == name)
    all {
      world.alive,
      Set("zeroPeriod", "tooLong").contains(reason),
      world' = {
        ...before,
        asked: world.asked + 1,
        generation: world.generation + 1,
        table:
          if (defect == "refusal clears the name") world.table.filter(timer => timer.name != name) else world.table,
        reserved: if (defect == "refusal keeps the old") world.reserved else cancelled(world.reserved, old),
        standing: world.standing.map(started => if (started.timer.name == name) { ...started, cut: true } else started),
      },
    }
  }

  action cancel(name: str): bool = {
    val old = world.table.filter(timer => timer.name == name)
    all {
      world.alive,
      world' = {
        ...before,
        table: world.table.filter(timer => timer.name != name),
        reserved: cancelled(world.reserved, old),
        standing: world.standing.filter(started => started.timer.name != name),
      },
    }
  }

  // The next message of a repeating timer, reserved when this one goes out.
  pure def following(message: Message): Message =
    { ...message, since: message.due, due: message.due + message.timer.every }

  // The scheduler sends what is due, and has a repeating timer wait again.
  action tick = {
    val now = world.now + 1
    world' = {
      ...before,
      now: now,
      reserved: world.reserved
        .filter(message => message.due != now or message.timer.every > 0)
        .map(message => if (message.due == now) following(message) else message),
      waiting: world.waiting.union(world.reserved.filter(message => message.due == now)),
    }
  }

  pure def terminated(w: World, defect: str): World = {
    ...w,
    table: Set(),
    reserved: if (defect == "end keeps all") w.reserved else cancelled(w.reserved, w.table),
    standing: Set(),
  }

  pure def stopped(w: World, defect: str): World = { ...terminated(w, defect), alive: false, waiting: Set() }

  // `(owner eq this) && timers.contains(name) && timers(name).generation == generation`
  def counts(timer: Timer, defect: str): bool = world.table.exists(mine => and {
    mine.name == timer.name,
    mine.owner == timer.owner or defect == "ignores the owner",
    or {
      (if (defect == "looks at the newest") world.generation else mine.generation) == timer.generation,
      defect == "ignores the generation",
    },
  })

  // The actor takes the message that has waited longest. The state function hears
  // an event if its timer still counts. The cell takes the others in any case.
  action receive(defect: str): bool = all {
    world.alive,
    nondet message = world.waiting.filter(a => world.waiting.forall(b => a == b or isBefore(a, b))).oneOf()
    val timer = message.timer
    val takes = counts(timer, defect) or (timer.carries != "event" and defect != "drops for the cell")
    val hears = takes and timer.carries == "event"
    val forgets = or {
      hears and timer.every == 0 and defect != "single keeps the name",
      hears and timer.every > 0 and defect == "ends a repeating",
      timer.carries == "question" and defect == "question clears the name",
    }
    val noted = {
      ...before,
      waiting: world.waiting.exclude(Set(message)),
      taken: Set({ timer: timer, stood: world.standing.exists(started => started.timer.id == timer.id) }),
      heard: if (hears) Set(timer.id) else Set(),
      answered: if (takes and timer.carries == "question") Set(timer.id) else Set(),
      table: if (forgets) world.table.filter(mine => mine.name != timer.name) else world.table,
      reserved:
        if (hears and defect == "ends a repeating") cancelled(world.reserved, Set(timer)) else world.reserved,
      standing: world.standing.filter(started => not(hears and timer.every == 0 and started.timer.id == timer.id)),
    }
    world' = if (takes and timer.carries == "pill") stopped(noted, defect) else noted
  }

  action restart(defect: str): bool = all {
    world.alive,
    world' = { ...terminated(before, defect), owner: world.owner + 1, generation: 0 },
  }

  action stop(defect: str): bool = all {
    world.alive,
    world' = stopped(before, defect),
  }

  // A stop and a pill leave nothing to do but to let time pass, and a restart
  // ends every timer. So they come seldom.
  action stepWith(defect: str): bool = {
    nondet ending = 1.to(8).oneOf()
    nondet name = NAMES.oneOf()
    nondet way = WAYS.oneOf()
    nondet ticks = Set(0, 1, 2).oneOf()
    nondet carries = (if (ending == 1) Set("pill") else CARRIED).oneOf()
    nondet reason = Set("zeroPeriod", "tooLong").oneOf()
    any {
      start(name, way, ticks, carries, defect),
      refuse(name, reason, defect),
      cancel(name),
      tick,
      receive(defect),
      all { ending <= 2, restart(defect) },
      all { ending == 1, stop(defect) },
    }
  }

  action step = stepWith("")

  // Restarts between starts of the same timers. The step above seldom brings a
  // timer of the instance before together with one that has its generation.
  action restartStepWith(defect: str): bool = {
    nondet name = NAMES.oneOf()
    nondet way = Set("single").oneOf()
    nondet ticks = Set(1).oneOf()
    nondet carries = Set("event").oneOf()
    any {
      start(name, way, ticks, carries, defect),
      tick,
      receive(defect),
      restart(defect),
    }
  }

  action restartStep = restartStepWith("")

  // Repeating timers whose messages are taken as they come. The first step above
  // ends most of them before their second message.
  action repeatStepWith(defect: str): bool = {
    nondet name = NAMES.oneOf()
    nondet way = WAYS.exclude(Set("single")).oneOf()
    nondet ticks = Set(1, 2).oneOf()
    nondet carries = CARRIED.oneOf()
    any {
      start(name, way, ticks, carries, defect),
      cancel(name),
      tick,
      receive(defect),
    }
  }

  action repeatStep = repeatStepWith("")

  // The state function hears nothing of a timer that was cancelled or replaced,
  // that it heard once already, or whose instance has ended.
  val endedTimersAreSilent =
    world.taken.forall(message => not(message.stood) implies not(world.heard.contains(message.timer.id)))
  val standingTimersAreHeard =
    world.taken.forall(message =>
      (message.stood and message.timer.carries == "event") implies world.heard.contains(message.timer.id))
  // A message for the cell cannot be taken back once it is in the mailbox.
  val theCellTakesWhatWasSent = world.taken.forall(message => and {
    message.timer.carries == "question" implies world.answered.contains(message.timer.id),
    message.timer.carries == "pill" implies not(world.alive),
  })
  val nothingIsReservedInVain = world.reserved.forall(message =>
    world.standing.exists(started => started.timer.id == message.timer.id and not(started.cut)))
  val repeatingTimersGoOn = world.standing.forall(started =>
    (started.timer.every > 0 and not(started.cut))
      implies world.reserved.exists(message => message.timer.id == started.timer.id))
  // `isTimerActive` holds for the name of a timer until something ends it. A
  // timer with a message for the cell ends only by a cancel, because the machine
  // does not see the message. A refused start leaves the name as it was.
  val namesAreActiveAsLongAsTheirTimers = and {
    world.table.forall(mine => world.standing.exists(started => started.timer.id == mine.id)),
    world.standing.forall(started => world.table.exists(mine => mine.id == started.timer.id)),
  }

  val invariant = and {
    endedTimersAreSilent,
    standingTimersAreHeard,
    theCellTakesWhatWasSent,
    nothingIsReservedInVain,
    repeatingTimersGoOn,
    namesAreActiveAsLongAsTheirTimers,
  }

  // Witnesses: each must be reachable.
  def tookEnded(carries: str): bool =
    world.taken.exists(message => message.timer.carries == carries and not(message.stood))
  val sawAnEventOfAnEndedTimer = tookEnded("event") and world.heard == Set()
  val sawAnswerOfAnEndedTimer = tookEnded("question") and world.answered != Set()
  val sawPillOfAnEndedTimer = tookEnded("pill") and not(world.alive)
  val sawEventOfTheInstanceBefore = world.taken.exists(message => world.table.exists(mine => and {
    mine.name == message.timer.name,
    mine.generation == message.timer.generation,
    mine.owner != message.timer.owner,
  }))
  def heardAndStanding(cut: bool): bool =
    world.standing.exists(started => started.cut == cut and world.heard.contains(started.timer.id))
  val sawRepeatingTimerHeard = heardAndStanding(false)
  val sawEventOfATimerWithoutItsReservation = heardAndStanding(true)
  val sawTwoTimersOfATick =
    world.waiting.exists(a => world.waiting.exists(b => a.due == b.due and a.timer.id != b.timer.id))
  // A repeating timer sends after one that was started later for the same tick.
  val sawARepeatingTimerComeSecond =
    world.waiting.exists(a => world.waiting.exists(b => a.timer.id < b.timer.id and a.due == b.due and isBefore(b, a)))

  val activeNames = world.table.map(timer => timer.name)

  // What the machine does for one name, up to the message in the mailbox.
  action fires(way: str, carries: str): bool = start("a", way, 1, carries, "").then(tick)

  run aSingleTimerIsHeardOnceTest =
    init
      .then(fires("single", "event"))
      .expect(world.reserved == Set() and activeNames == Set("a"))
      .then(receive(""))
      .expect(world.heard == Set(1) and activeNames == Set() and invariant)

  run aRepeatingTimerIsHeardAgainTest =
    init
      .then(2.reps(_ => fires("fixedDelay", "event")))
      .then(receive(""))
      .expect(world.heard == Set() and invariant)
      .then(2.reps(_ => tick.then(receive("")).expect(world.heard == Set(2) and invariant)))

  // FSMTimingSpec, "cancel a timer whose message waits in the mailbox".
  run aCancelSilencesAWaitingEventTest =
    init
      .then(fires("single", "event"))
      .then(cancel("a"))
      .then(receive(""))
      .expect(world.heard == Set() and invariant)

  run aPillOutlivesItsCancelTest =
    init
      .then(fires("single", "pill"))
      .then(cancel("a"))
      .expect(activeNames == Set() and world.alive)
      .then(receive(""))
      .expect(not(world.alive) and invariant)

  // The machine never sees the question, so its timer keeps the name.
  run aQuestionLeavesTheNameActiveTest =
    init
      .then(fires("single", "question"))
      .then(receive(""))
      .expect(world.answered == Set(1) and activeNames == Set("a") and invariant)

  run aRefusedStartEndsTheOldTimerTest =
    init
      .then(start("a", "single", 1, "event", ""))
      .then(refuse("a", "zeroPeriod", ""))
      .expect(world.reserved == Set() and activeNames == Set("a") and invariant)
      .then(tick)
      .expect(world.waiting == Set())

  run aRefusedStartLeavesAWaitingEventTest =
    init
      .then(fires("single", "event"))
      .then(refuse("a", "tooLong", ""))
      .then(receive(""))
      .expect(world.heard == Set(1) and activeNames == Set() and invariant)

  // The new instance counts its generations from the beginning. So its timer `b`
  // differs from the one of the instance before only in the owner.
  action restartsBetween(defect: str): bool =
    start("a", "single", 1, "event", defect)
      .then(start("b", "single", 1, "event", defect))
      .then(tick)
      .then(receive(defect))
      .then(restart(defect))
      .then(start("a", "single", 2, "event", defect))
      .then(start("b", "single", 2, "event", defect))
      .then(receive(defect))

  run aRestartSilencesTheInstanceBeforeTest =
    init
      .then(restartsBetween(""))
      .expect(world.owner == 2 and world.heard == Set() and activeNames == NAMES and invariant)

  // Negative controls.

  action stepBugIgnoresTheGeneration = stepWith("ignores the generation")
  run bugIgnoresTheGenerationTest =
    init
      .then(2.reps(_ => fires("single", "event")))
      .then(receive("ignores the generation"))
      .expect(not(endedTimersAreSilent))

  action stepBugIgnoresTheOwner = restartStepWith("ignores the owner")
  run bugIgnoresTheOwnerTest =
    init.then(restartsBetween("ignores the owner")).expect(not(endedTimersAreSilent))

  action stepBugLooksAtTheNewest = stepWith("looks at the newest")
  run bugLooksAtTheNewestTest =
    init
      .then(fires("single", "event"))
      .then(start("b", "single", 1, "event", ""))
      .then(receive("looks at the newest"))
      .expect(not(standingTimersAreHeard))

  action stepBugDropsForTheCell = stepWith("drops for the cell")
  run bugDropsForTheCellTest =
    init
      .then(fires("single", "pill"))
      .then(cancel("a"))
      .then(receive("drops for the cell"))
      .expect(not(theCellTakesWhatWasSent))

  action stepBugStartKeepsTheOld = stepWith("start keeps the old")
  run bugStartKeepsTheOldTest =
    init
      .then(2.reps(_ => start("a", "single", 1, "event", "start keeps the old")))
      .expect(not(nothingIsReservedInVain))

  action stepBugRefusalKeepsTheOld = stepWith("refusal keeps the old")
  run bugRefusalKeepsTheOldTest =
    init
      .then(start("a", "single", 1, "event", ""))
      .then(refuse("a", "zeroPeriod", "refusal keeps the old"))
      .expect(not(nothingIsReservedInVain))

  action stepBugEndKeepsAll = stepWith("end keeps all")
  run bugEndKeepsAllTest =
    init
      .then(start("a", "single", 1, "event", ""))
      .then(stop("end keeps all"))
      .expect(not(nothingIsReservedInVain))

  action stepBugEndsARepeating = repeatStepWith("ends a repeating")
  run bugEndsARepeatingTest =
    init
      .then(fires("fixedRate", "event"))
      .then(receive("ends a repeating"))
      .expect(not(repeatingTimersGoOn))

  action stepBugRefusalClearsTheName = stepWith("refusal clears the name")
  run bugRefusalClearsTheNameTest =
    init
      .then(start("a", "single", 1, "event", ""))
      .then(refuse("a", "tooLong", "refusal clears the name"))
      .expect(not(namesAreActiveAsLongAsTheirTimers))

  action stepBugSingleKeepsTheName = stepWith("single keeps the name")
  run bugSingleKeepsTheNameTest =
    init
      .then(fires("single", "event"))
      .then(receive("single keeps the name"))
      .expect(not(namesAreActiveAsLongAsTheirTimers))

  action stepBugQuestionClearsTheName = stepWith("question clears the name")
  run bugQuestionClearsTheNameTest =
    init
      .then(fires("single", "question"))
      .then(receive("question clears the name"))
      .expect(not(namesAreActiveAsLongAsTheirTimers))
}
