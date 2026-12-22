// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// How a driver of the system runs the work of the system's scheduler (#938,
// fixed in #962; #1421). `run_one` and `run_until_idle` of `ActorSystem` and
// of `WeakActorSystem` first fire every task whose time has come
// (`LightArrayRevolverScheduler::fire_due_tasks`), without the system's
// permit, and then deliver: the messages that work sends are among those the
// same call delivers. Pekko's scheduler runs on a thread of its own
// (`LightArrayRevolverScheduler.scala`); fraktor moves it inside the driver
// (#931, design D7), so a system that is driven fires its due work.
//
// One actor receives every message. A task is either work put on
// `ActorSystem::scheduler()` (`scheduleWork`) or a single timer of the
// actor's `timers()`, started when the actor handles `Start` (`tellStart`).
// Each task sends one payload to the actor. A new task waits in the
// scheduler's queue until a drive takes it into the wheel, after it fires
// the due work and before it delivers; a timer started while a drive
// delivers waits for the next drive. Every task has the same delay, and
// `elapse` moves the clock past the deadline of every task in the wheel, so
// the order in which tasks become due is the order they were scheduled.
// `elapse` waits until no task is queued: a task the wheel has not taken
// counts its delay from the drive that takes it, while Pekko's scheduler
// thread takes it within a tick (#1488), so the spec leaves that case out.
// Real time and the wheel's ticks are not modelled.
module system_scheduler_drive {
  type Driver = System | Weak
  type Entry = Start(int) | Payload(int)

  pure val Ids = Set(1, 2, 3)
  pure val Drivers = Set(System, Weak)

  // Scheduled, not yet taken into the wheel.
  var queued: List[int]
  // In the wheel, the deadline not yet passed.
  var pending: List[int]
  // The deadline passed, not yet fired.
  var due: List[int]
  // The actor's mailbox.
  var mailbox: List[Entry]
  // The payloads the actor handled, in order.
  var delivered: List[int]
  // What the last `run_one` returned (false after any other action).
  var lastDelivered: bool
  var used: Set[int]
  var lastAction: str

  // The mailbox once the due work has fired: each due task's payload goes
  // behind what is already waiting.
  pure def afterFiring(box: List[Entry], ready: List[int]): List[Entry] =
    box.concat(ready.foldl(List(), (entries, m) => entries.append(Payload(m))))
  pure def dueAfterFiring(ready: List[int]): List[int] = List()

  // Handling one entry: a `Start` starts the timer, a payload is delivered.
  pure def handle(e: Entry, scheduled: List[int], seen: List[int]): (List[int], List[int]) = match e {
    | Start(m) => (scheduled.append(m), seen)
    | Payload(m) => (scheduled, seen.append(m))
  }

  action initState = all {
    queued' = List(),
    pending' = List(),
    due' = List(),
    mailbox' = List(),
    delivered' = List(),
    lastDelivered' = false,
    used' = Set(),
    lastAction' = "init",
  }

  action init = initState

  action scheduleWork(m: int): bool = all {
    not(used.contains(m)),
    queued' = queued.append(m),
    pending' = pending,
    due' = due,
    mailbox' = mailbox,
    delivered' = delivered,
    lastDelivered' = false,
    used' = used.union(Set(m)),
    lastAction' = "scheduleWork",
  }

  action tellStart(m: int): bool = all {
    not(used.contains(m)),
    queued' = queued,
    pending' = pending,
    due' = due,
    mailbox' = mailbox.append(Start(m)),
    delivered' = delivered,
    lastDelivered' = false,
    used' = used.union(Set(m)),
    lastAction' = "tellStart",
  }

  action tell(m: int): bool = all {
    not(used.contains(m)),
    queued' = queued,
    pending' = pending,
    due' = due,
    mailbox' = mailbox.append(Payload(m)),
    delivered' = delivered,
    lastDelivered' = false,
    used' = used.union(Set(m)),
    lastAction' = "tell",
  }

  action elapse = all {
    queued == List(),
    pending != List(),
    queued' = queued,
    pending' = List(),
    due' = due.concat(pending),
    mailbox' = mailbox,
    delivered' = delivered,
    lastDelivered' = false,
    used' = used,
    lastAction' = "elapse",
  }

  // Takes the queued tasks into the wheel and hands at most one entry of
  // `ready` (the mailbox once the due work has fired) to the actor. The two
  // branches keep `head` and `tail` off an empty list.
  action runOneWith(ready: List[Entry], firedLater: List[int]): bool = any {
    all {
      ready != List(),
      queued' = handle(ready.head(), List(), delivered)._1,
      delivered' = handle(ready.head(), List(), delivered)._2,
      mailbox' = afterFiring(ready.tail(), firedLater),
      lastDelivered' = true,
    },
    all {
      ready == List(),
      queued' = List(),
      delivered' = delivered,
      mailbox' = afterFiring(List(), firedLater),
      lastDelivered' = false,
    },
  }

  // Fires the due work, then delivers at most one entry.
  action runOne(d: Driver): bool = all {
    Drivers.contains(d),
    runOneWith(afterFiring(mailbox, due), List()),
    pending' = pending.concat(queued),
    due' = dueAfterFiring(due),
    used' = used,
    lastAction' = "runOne",
  }

  // Fires the due work, takes the queued tasks into the wheel, then hands
  // every entry to the actor. A timer that a `Start` starts here waits in
  // the queue.
  action runUntilIdle(d: Driver): bool = {
    val readyForAll = afterFiring(mailbox, due)
    val handled = readyForAll.foldl((List(), delivered), (acc, e) => handle(e, acc._1, acc._2))
    all {
      Drivers.contains(d),
      queued' = handled._1,
      pending' = pending.concat(queued),
      due' = dueAfterFiring(due),
      mailbox' = List(),
      delivered' = handled._2,
      lastDelivered' = false,
      used' = used,
      lastAction' = "runUntilIdle",
    }
  }

  action step = {
    nondet m = Ids.oneOf()
    nondet d = Drivers.oneOf()
    any {
      scheduleWork(m),
      tellStart(m),
      tell(m),
      elapse,
      runOne(d),
      runUntilIdle(d),
    }
  }

  // A drive leaves no work whose time has come unfired.
  val drivesFireDueWork = (lastAction == "runOne" or lastAction == "runUntilIdle") implies due == List()
  // `run_until_idle` delivers what the work it fired sent, in the same call.
  val idleLeavesNothing = lastAction == "runUntilIdle" implies mailbox == List()
  // `run_one` delivers when anything was waiting or due.
  val runOneDeliversWhatFired = (lastAction == "runOne" and not(lastDelivered)) implies mailbox == List()
  val invariant = drivesFireDueWork and idleLeavesNothing and runOneDeliversWhatFired

  // Work on the system scheduler fires once its deadline passes, and the
  // same `run_until_idle` delivers its message.
  run scheduledWorkFiresOnRunUntilIdleTest =
    init
      .then(scheduleWork(1))
      .then(runUntilIdle(System))
      .expect(delivered == List() and pending == List(1) and invariant)
      .then(elapse)
      .then(runUntilIdle(System))
      .expect(delivered == List(1) and due == List() and mailbox == List() and invariant)

  // A timer of the actor's `timers()` fires on `run_one`, which delivers it.
  // The drive that delivers `Start` leaves the timer queued; the next one
  // takes it.
  run timerFiresOnRunOneTest =
    init
      .then(tellStart(1))
      .then(runOne(System))
      .expect(lastDelivered and queued == List(1) and delivered == List() and invariant)
      .then(runOne(System))
      .expect(not(lastDelivered) and pending == List(1) and invariant)
      .then(elapse)
      .then(runOne(System))
      .expect(lastDelivered and delivered == List(1) and invariant)
      .then(runOne(System))
      .expect(not(lastDelivered) and invariant)

  // The drives of `WeakActorSystem` fire the due work the same way.
  run weakDriverFiresTest =
    init
      .then(scheduleWork(1))
      .then(runOne(Weak))
      .then(elapse)
      .then(runOne(Weak))
      .expect(lastDelivered and delivered == List(1) and invariant)
      .then(tellStart(2))
      .then(runUntilIdle(Weak))
      .then(runUntilIdle(Weak))
      .then(elapse)
      .then(runUntilIdle(Weak))
      .expect(delivered == List(1, 2) and invariant)

  // A message already waiting goes first; the fired payload follows it.
  run waitingMessageGoesBeforeFiredWorkTest =
    init
      .then(scheduleWork(2))
      .then(runUntilIdle(System))
      .then(tell(1))
      .then(elapse)
      .then(runOne(System))
      .expect(lastDelivered and delivered == List(1) and mailbox == List(Payload(2)) and invariant)
      .then(runOne(System))
      .expect(lastDelivered and delivered == List(1, 2) and invariant)
      .then(runOne(System))
      .expect(not(lastDelivered) and invariant)

  // Negative controls: the shapes the invariants reject.

  // #938 before the fix: the drive does not move the scheduler, so the due
  // work stays unfired.
  pure def handleAll(box: List[Entry], scheduled: List[int], seen: List[int]): (List[int], List[int]) =
    box.foldl((scheduled, seen), (acc, e) => handle(e, acc._1, acc._2))

  action bugDriveWithoutScheduler = all {
    queued' = handleAll(mailbox, queued, delivered)._1,
    pending' = pending,
    due' = due,
    mailbox' = List(),
    delivered' = handleAll(mailbox, pending, delivered)._2,
    lastDelivered' = false,
    used' = used,
    lastAction' = "runUntilIdle",
  }

  run bugDriveWithoutSchedulerTest =
    init
      .then(scheduleWork(1))
      .then(runUntilIdle(System))
      .then(elapse)
      .then(bugDriveWithoutScheduler)
      .expect(not(drivesFireDueWork) and delivered == List())

  // The work fires after the delivery, so its message waits for the next
  // call.
  action bugFireAfterDelivery = all {
    queued' = handleAll(mailbox, List(), delivered)._1,
    pending' = pending.concat(queued),
    due' = List(),
    mailbox' = afterFiring(List(), due),
    delivered' = handleAll(mailbox, pending, delivered)._2,
    lastDelivered' = false,
    used' = used,
    lastAction' = "runUntilIdle",
  }

  run bugFireAfterDeliveryTest =
    init
      .then(scheduleWork(1))
      .then(runUntilIdle(System))
      .then(elapse)
      .then(bugFireAfterDelivery)
      .expect(not(idleLeavesNothing) and delivered == List())
}
