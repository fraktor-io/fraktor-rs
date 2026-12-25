// spec-kind: impl
// How a cell takes its lock and lets it go (#2379): `LockCell`
// (crates/actor/kernel/src/kernel/sync/lock_cell.rs) on a `RawLock`
// (crates/actor/port/src/sync/raw_lock.rs).
//
// A lock offers one of two ways in. A lock that writes `try_acquire` and
// `release` is taken in one call and let go in another, and the section's
// code runs in between. A lock that keeps the port's defaults runs that code
// inside `lock` or `try_lock`. A lock of the first kind runs closed sections
// too: a context that finds it held waits in `lock`.
//
// Every take has the same stages, whichever way in it used. Each stage is a
// step of its own here, because the order of the steps and the way out of the
// code are what can go wrong once taking and letting go are apart:
//
//   taken    the raw lock is held; the record does not name the holder yet
//   inside   the record names the holder, and the section's code runs
//   cleared  the code has returned or unwound and the record names no one;
//            the raw lock is still held
//
// How a thread sleeps for a held lock and is woken is in `std_raw_lock.qnt`,
// and how sections nest is in `lock_owner.qnt`.
//
// Pekko v2.0.0, in actor/src/main/scala/org/apache/pekko/:
//   actor/RepointableActorRef.scala:319-323, `UnstartedCell.locked`: take the
//     lock, run the body, let go in `finally`. `with` keeps this order, and
//     lets go on every way out as `finally` does.
//   actor/ActorRef.scala:903-926, `FunctionRef.sendTerminated`: the section
//     (:903-918) hands out what it found, and the calls to other actors come
//     after it. The kernel uses the sections of a cell the same way.
//
// Changed on purpose, with the reason:
//   - The holder is not let in again. `ReentrantLock`
//     (actor/RepointableActorRef.scala:214) and `synchronized` let it in, and
//     `replaceWith` (:224-250) counts on that: what it sends on may queue more
//     on the same cell. A section of a cell has the only `&mut` to the value,
//     so no second one may run inside it: `with` panics and names both places,
//     and `try_with` refuses (#1294). Code that has to enter again takes
//     `ReentrantCell` instead (`reentrant_lock.qnt`). No code of a user runs
//     inside a section (`LockCell`), so a user does not meet the panic.
//   - The state has a `record` of the holder. A JVM lock knows its holder. A
//     lock of the port does not, so the cell keeps the record next to it. In
//     `taken` and `cleared` the lock is held and the record names no one.
//   - The state has the way in (`offers`, `way`). A `ReentrantLock` is always
//     taken in one call and let go in another. A lock of the port may only be
//     able to run closed sections, as one that masks interrupts meanwhile
//     (#1286).
//   - The state has what a context found when it asked (`foundHeld`).
//     `ReentrantLock.lock` asks and waits in one call. The port has a call
//     that asks and a call that may put its caller to sleep, and the cell must
//     not make the second one for a free lock.
//   - `try_with` has no original. Pekko takes no lock where the kernel calls
//     it: the context of a logger is a field (event/Logging.scala:1644), and
//     `ManagedActorClassification` swaps its mappings and tries again
//     (event/EventBus.scala:309-330). `try_with` gives up at once instead.
//     What its callers do then is outside this model.
//
// Rust-specific transitions:
//   (1) in-flight: a context holds the raw lock while the record does not
//       name it (`taken`, `cleared`). The other context meets both stages.
//   (2) unwound before completion: `unwindFrom`. The code does not finish,
//       and the lock is let go by a `Drop`.
//   (3) re-entry: the holder calls `with` (`reenter`) or `try_with`
//       (`refuse`) again from inside its own section.
module lock_take_release {
  type Tid = str
  type Way = str
  type Stage = str

  pure val TA = "A"
  pure val TB = "B"
  pure val NoOne = ""
  pure val Tids = Set(TA, TB)

  // What a lock offers: `try_acquire` and `release`, or closed sections only.
  pure val Calls = "calls"
  pure val Sections = "sections"
  pure val Offers = Set(Calls, Sections)

  // The calls of the raw lock that let a context in, and "" for a context that
  // does not hold the lock.
  pure val TryAcquire = "try_acquire"
  pure val TryLock = "try_lock"
  pure val Lock = "lock"
  pure val NoWay = ""

  // The call that finds out whether a lock is free. `try_acquire` on a lock
  // that keeps the port's defaults only says that it cannot tell.
  pure def askingCall(offered: str): Way = if (offered == Calls) TryAcquire else TryLock

  // The method of the cell that a context calls.
  pure val With = "with"
  pure val TryWith = "try_with"
  pure val Methods = Set(With, TryWith)

  pure val Idle = "idle"
  pure val Waiting = "waiting"
  pure val Taken = "taken"
  pure val Inside = "inside"
  pure val Cleared = "cleared"

  var offers: str
  var stage: Tid -> Stage
  // The way in that each context used for the lock it holds.
  var way: Tid -> Way
  // Whether each context found the lock held when it asked for it.
  var foundHeld: Tid -> bool
  // Who holds the raw lock, and whom the owner record names.
  var holder: Tid
  var record: Tid
  var reentryPanics: int

  action initWith(offered: str): bool = all {
    offers' = offered,
    stage' = Tids.mapBy(_ => Idle),
    way' = Tids.mapBy(_ => NoWay),
    foundHeld' = Tids.mapBy(_ => false),
    holder' = NoOne,
    record' = NoOne,
    reentryPanics' = 0,
  }

  action init = {
    nondet offered = Offers.oneOf()
    initWith(offered)
  }

  def holds(t: Tid): bool = Set(Taken, Inside, Cleared).contains(stage.get(t))

  action holderUnchanged: bool = all { way' = way, holder' = holder, foundHeld' = foundHeld }
  action recordUnchanged: bool = all { record' = record, reentryPanics' = reentryPanics }

  // The raw lock lets `t` in through `usedWay`.
  action take(t: Tid, usedWay: Way): bool = all {
    offers' = offers,
    stage' = stage.set(t, Taken),
    way' = way.set(t, usedWay),
    holder' = t,
    foundHeld' = foundHeld,
    recordUnchanged,
  }

  // `with` or `try_with` on the free lock: `try_acquire` takes it when the
  // lock offers that, and `try_lock` opens a closed section when it does not.
  action takeFree(t: Tid, method: str): bool = all {
    stage.get(t) == Idle,
    holder == NoOne,
    Methods.contains(method),
    take(t, askingCall(offers)),
  }

  // `with` on a lock that the other context holds: the call that asks takes
  // nothing, the record does not name `t`, and `t` waits in `lock`.
  action findHeld(t: Tid): bool = all {
    stage.get(t) == Idle,
    holder != NoOne,
    offers' = offers,
    stage' = stage.set(t, Waiting),
    way' = way,
    holder' = holder,
    foundHeld' = foundHeld.set(t, true),
    recordUnchanged,
  }

  // The lock that `t` waits for is free, and the closed section opens.
  action openSection(t: Tid): bool = all {
    stage.get(t) == Waiting,
    holder == NoOne,
    take(t, Lock),
  }

  // The cell records the holder and runs the section's code.
  action recordHolder(t: Tid): bool = all {
    stage.get(t) == Taken,
    offers' = offers,
    stage' = stage.set(t, Inside),
    holderUnchanged,
    record' = t,
    reentryPanics' = reentryPanics,
  }

  // The holder calls `with` again from inside: the call panics, the code
  // catches the panic, and the lock stays held.
  action reenter(t: Tid): bool = all {
    stage.get(t) == Inside,
    offers' = offers,
    stage' = stage,
    holderUnchanged,
    record' = record,
    reentryPanics' = reentryPanics + 1,
  }

  // `try_with` on a held lock, the caller's own included: it returns at once
  // and changes nothing.
  action refuse(t: Tid): bool = all {
    stage.get(t) == Idle or stage.get(t) == Inside,
    holder != NoOne,
    offers' = offers,
    stage' = stage,
    holderUnchanged,
    recordUnchanged,
  }

  // The section's code ends, and the record is cleared before the raw lock
  // goes.
  action endCode(t: Tid): bool = all {
    stage.get(t) == Inside,
    offers' = offers,
    stage' = stage.set(t, Cleared),
    holderUnchanged,
    record' = NoOne,
    reentryPanics' = reentryPanics,
  }

  action returnFrom(t: Tid): bool = endCode(t)
  action unwindFrom(t: Tid): bool = endCode(t)

  // The raw lock goes, through `release` or at the end of the closed
  // section, and the call of the cell returns or unwinds.
  action letGo(t: Tid): bool = all {
    stage.get(t) == Cleared,
    offers' = offers,
    stage' = stage.set(t, Idle),
    way' = way.set(t, NoWay),
    holder' = NoOne,
    foundHeld' = foundHeld.set(t, false),
    recordUnchanged,
  }

  action step = {
    nondet t = Tids.oneOf()
    nondet method = Methods.oneOf()
    any {
      takeFree(t, method),
      findHeld(t),
      openSection(t),
      recordHolder(t),
      reenter(t),
      refuse(t),
      returnFrom(t),
      unwindFrom(t),
      letGo(t),
    }
  }

  // The section's code runs in one context at a time.
  val oneContextInside = Tids.filter(t => stage.get(t) == Inside).size() <= 1
  // The raw lock is held from the take to `letGo` and at no other time, so it
  // comes free on every way out, and never earlier.
  val heldFromTakeToLetGo = Tids.forall(t => holds(t) iff (holder == t))
  // The record names the context whose code runs, and no one otherwise.
  val recordNamesTheOneInside = Tids.forall(t => (stage.get(t) == Inside) iff (record == t))
  // Only a lock that offers the two calls is taken with them, so a lock that
  // keeps the port's defaults never gets a `release`. A lock that offers them
  // is not asked with `try_lock`.
  val waysMatchTheLock = Tids.forall(t => all {
    (way.get(t) == NoWay) iff not(holds(t)),
    (way.get(t) == TryAcquire) implies (offers == Calls),
    (way.get(t) == TryLock) implies (offers == Sections),
  })
  // `lock` may put its caller to sleep, so it is called for a lock that was
  // found held, and for no other.
  val lockIsForAHeldLock = Tids.forall(t =>
    (stage.get(t) == Waiting or way.get(t) == Lock) iff foundHeld.get(t)
  )

  val invariant = all {
    oneContextInside,
    heldFromTakeToLetGo,
    recordNamesTheOneInside,
    waysMatchTheLock,
    lockIsForAHeldLock,
  }

  // A section whose code returns lets the lock go, and the other context
  // takes the free lock with the same call.
  run returnLetsTheLockGoTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(returnFrom(TA))
      .then(letGo(TA))
      .then(takeFree(TB, TryWith))
      .expect(holder == TB and way.get(TB) == TryAcquire)

  // Code that unwinds leaves by the same steps, and the context that waited
  // gets the lock in a closed section.
  run unwindLetsTheWaiterInTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(findHeld(TB))
      .then(unwindFrom(TA))
      .then(all { assert(holder == TA and record == NoOne), letGo(TA) })
      .then(openSection(TB))
      .then(recordHolder(TB))
      .expect(record == TB and way.get(TB) == Lock)

  // A lock that keeps the port's defaults goes through closed sections only:
  // `try_lock` when it is free, and `lock` when it was found held.
  run defaultsUseClosedSectionsTest =
    initWith(Sections)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(findHeld(TB))
      .then(unwindFrom(TA))
      .then(all { assert(way.get(TA) == TryLock), letGo(TA) })
      .then(openSection(TB))
      .expect(way.get(TB) == Lock and foundHeld.get(TB))

  // The holder's own calls from inside: `with` panics, `try_with` refuses,
  // and the lock stays held.
  run callsFromInsideTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(reenter(TA))
      .then(refuse(TA))
      .expect(reentryPanics == 1 and holder == TA and record == TA)

  // The record names no one between the end of the code and the release, and
  // the other context still finds the lock held.
  run clearedLockIsStillHeldTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(returnFrom(TA))
      .then(refuse(TB))
      .then(findHeld(TB))
      .expect(record == NoOne and holder == TA and stage.get(TB) == Waiting)

  // Negative-control bug actions (#1876, not wired into `step`).

  // Code that unwinds leaves without letting the raw lock go.
  action unwindFromBugKeepsTheLock(t: Tid): bool = all {
    stage.get(t) == Inside,
    offers' = offers,
    stage' = stage.set(t, Idle),
    way' = way.set(t, NoWay),
    holder' = holder,
    foundHeld' = foundHeld.set(t, false),
    record' = NoOne,
    reentryPanics' = reentryPanics,
  }

  // The raw lock goes before the record is cleared.
  action letGoBugBeforeTheRecord(t: Tid): bool = all {
    stage.get(t) == Inside,
    offers' = offers,
    stage' = stage.set(t, Idle),
    way' = way.set(t, NoWay),
    holder' = NoOne,
    foundHeld' = foundHeld.set(t, false),
    recordUnchanged,
  }

  // The rest of `letGoBugBeforeTheRecord`: the record is cleared too late.
  action clearRecordBugLate(t: Tid): bool = all {
    stage.get(t) == Idle,
    offers' = offers,
    stage' = stage,
    holderUnchanged,
    record' = NoOne,
    reentryPanics' = reentryPanics,
  }

  // The section's code runs without a record of its holder.
  action enterBugWithoutARecord(t: Tid): bool = all {
    stage.get(t) == Taken,
    offers' = offers,
    stage' = stage.set(t, Inside),
    holderUnchanged,
    recordUnchanged,
  }

  // `try_acquire` takes a lock that is held.
  action takeBugIgnoresTheHolder(t: Tid): bool = all {
    stage.get(t) == Idle,
    holder != NoOne,
    take(t, askingCall(offers)),
  }

  // The cell counts a lock that keeps the defaults as taken by `try_acquire`,
  // and would call the `release` that the lock never wrote.
  action takeBugCallsADefault(t: Tid): bool = all {
    stage.get(t) == Idle,
    holder == NoOne,
    offers == Sections,
    take(t, TryAcquire),
  }

  // The cell opens a closed section of a free lock that offers the two calls.
  action takeBugRunsASection(t: Tid): bool = all {
    stage.get(t) == Idle,
    holder == NoOne,
    offers == Calls,
    take(t, TryLock),
  }

  // The cell goes straight to `lock` for a lock that keeps the defaults, also
  // when the lock is free.
  action waitBugForAFreeLock(t: Tid): bool = all {
    stage.get(t) == Idle,
    holder == NoOne,
    offers == Sections,
    offers' = offers,
    stage' = stage.set(t, Waiting),
    holderUnchanged,
    recordUnchanged,
  }

  // Negative controls (#1876): broken transitions must violate `invariant`.

  // A lock that an unwind leaves held: the next `with` waits for ever.
  run bugUnwindKeepsTheLockTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(unwindFromBugKeepsTheLock(TA))
      .expect(not(heldFromTakeToLetGo) and not(invariant))

  // A record that is cleared late erases the name of the next holder, whose
  // re-entry then waits for itself instead of panicking.
  run bugLateClearErasesTheNextHolderTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(letGoBugBeforeTheRecord(TA))
      .then(all { assert(not(recordNamesTheOneInside) and not(invariant)), takeFree(TB, With) })
      .then(recordHolder(TB))
      .then(clearRecordBugLate(TA))
      .expect(stage.get(TB) == Inside and record == NoOne and not(recordNamesTheOneInside) and not(invariant))

  run bugCodeRunsWithoutARecordTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(enterBugWithoutARecord(TA))
      .expect(not(recordNamesTheOneInside) and not(invariant))

  // Two contexts run the section's code at the same time.
  run bugTakeIgnoresTheHolderTest =
    initWith(Calls)
      .then(takeFree(TA, With))
      .then(recordHolder(TA))
      .then(takeBugIgnoresTheHolder(TB))
      .then(all { assert(not(heldFromTakeToLetGo)), recordHolder(TB) })
      .expect(not(oneContextInside) and not(invariant))

  run bugDefaultIsReleasedTest =
    initWith(Sections)
      .then(takeBugCallsADefault(TA))
      .expect(not(waysMatchTheLock) and not(invariant))

  run bugTheTwoCallsAreNotUsedTest =
    initWith(Calls)
      .then(takeBugRunsASection(TA))
      .expect(not(waysMatchTheLock) and not(invariant))

  // A caller that must not sleep can no longer take a free lock.
  run bugAFreeLockIsWaitedForTest =
    initWith(Sections)
      .then(waitBugForAFreeLock(TA))
      .then(all { assert(not(lockIsForAHeldLock) and not(invariant)), openSection(TA) })
      .expect(way.get(TA) == Lock and not(lockIsForAHeldLock) and not(invariant))
}
