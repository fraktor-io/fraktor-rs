// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The kernel's cell for a value that contexts read one after the other, until
// one of them takes it out (#2535): `LendCell`, with `Lent` and `WaiterList`
// (crates/actor/kernel/src/kernel/sync/{lend_cell,lent,waiter_list}.rs).
//
// The cell is for messages. In Pekko v2.0.0, in
// actor/src/main/scala/org/apache/pekko/, a message is an object that everybody
// may read at the same time:
// - `dispatch/AbstractDispatcher.scala:35`: `Envelope` holds the message as a
//   plain reference.
// - `actor/ActorRef.scala:564`: `DeadLetter` holds the same reference, and
//   `event/EventBus.scala:174` hands one `DeadLetter` to each subscriber.
// So no reader there waits, and nobody takes the message away.
//
// Changed on purpose: in Rust a message need only be `Send`, so two threads may
// not read it at the same time, and the actor that receives it gets it by
// value. A reader has the value alone and gives it back. Whoever comes
// meanwhile waits. What stays as in Pekko is that every reader that comes
// before the taker reads the value.
//
// A step is what one context does between two calls to its execution host. A
// context that finds the value lent asks the host for a signal (`foundLent`),
// then adds it to the list, looks again, and sleeps on it (`asleep`). Between
// those calls the replay stops the real cell and lets the others run. The
// smaller steps, such as the reader that has given the value back and has not
// yet raised the signals, depend on the memory orders, which a model does not
// have. loom tries them (tools/kernel-loom-tests/src/lend_cell.rs).
//
// Left out: a host without signals, where a context looks again and again, and
// a reader that asks for the value it has, which waits for itself.
//
// Broken modes (negative controls), each with an `init` of its own:
//   wakesNobody : a reader gives the value back and raises no signal
//   sleepsWithoutLooking : a context does not look again after it has added
//     its signal
//   lendsTwice : a context gets a value that another one is reading
//   takeLeavesTheValue : the cell keeps a value that was taken
//   leaksTheValue : the cell goes without dropping its value
module lend_cell {
  type Context = str

  pure val CONTEXTS = Set("A", "B", "C")
  pure val NOBODY = ""

  // What is broken: "nothing", or a mode of the list above.
  var broken: str
  // What each context is doing: "idle", "foundLent", "asleep" or "reading".
  var phase: Context -> str
  // What each context asked for last: "nothing", "lend" or "take".
  var asked: Context -> str
  // What each context got last: "nothing", "none", "lent" or "taken".
  var got: Context -> str
  // Where the value is: "inside", "lent" or "empty".
  var place: str
  // The contexts whose signal is in the list.
  var listed: Set[Context]
  // The contexts whose signal is raised.
  var raised: Set[Context]
  // The context that has taken the value and has not dropped it yet.
  var taker: Context
  // How often the value was dropped.
  var drops: int
  // Whether the cell is still there.
  var open: bool

  action initIn(what: str): bool = all {
    broken' = what,
    phase' = CONTEXTS.mapBy(_ => "idle"),
    asked' = CONTEXTS.mapBy(_ => "nothing"),
    got' = CONTEXTS.mapBy(_ => "nothing"),
    place' = "inside",
    listed' = Set(),
    raised' = Set(),
    taker' = NOBODY,
    drops' = 0,
    open' = true,
  }
  action init = initIn("nothing")
  action initWakesNobody = initIn("wakesNobody")
  action initSleepsWithoutLooking = initIn("sleepsWithoutLooking")
  action initLendsTwice = initIn("lendsTwice")
  action initTakeLeavesTheValue = initIn("takeLeavesTheValue")
  action initLeaksTheValue = initIn("leaksTheValue")

  // The context gets an answer: the value, or that it is gone. A signal that
  // is still in the list belongs to nobody then.
  action answer(c: Context, want: str): bool = all {
    phase' = phase.set(c, if (place == "inside" and want == "lend") "reading" else "idle"),
    got' = got.set(c, if (place == "empty") "none" else if (want == "lend") "lent" else "taken"),
    taker' = if (place == "inside" and want == "take") c else taker,
    place' =
      if (place == "empty") "empty"
      else if (want == "lend") "lent"
      else if (broken == "takeLeavesTheValue") "inside"
      else "empty",
    listed' = listed.exclude(Set(c)),
    raised' = raised.exclude(Set(c)),
  }

  action ask(c: Context, want: str): bool = all {
    open,
    phase.get(c) == "idle",
    asked' = asked.set(c, want),
    if (place == "lent") all {
      phase' = phase.set(c, if (broken == "lendsTwice") "reading" else "foundLent"),
      got' = if (broken == "lendsTwice") got.set(c, "lent") else got,
      taker' = taker,
      place' = place,
      listed' = listed,
      raised' = raised,
    } else answer(c, want),
    drops' = drops,
    open' = open,
    broken' = broken,
  }

  // A context asks to read the value.
  action lend(c: Context): bool = ask(c, "lend")

  // A context asks for the value for good. One that has it asks no more.
  action take(c: Context): bool = all {
    taker != c,
    ask(c, "take"),
  }

  // The context adds its signal to the list, and only then looks again. It
  // sleeps if the value is still lent.
  action addAndLook(c: Context): bool = all {
    asked' = asked,
    if (place == "lent" or (broken == "sleepsWithoutLooking" and phase.get(c) == "foundLent")) all {
      phase' = phase.set(c, "asleep"),
      got' = got,
      taker' = taker,
      place' = place,
      listed' = listed.union(Set(c)),
      raised' = raised.exclude(Set(c)),
    } else answer(c, asked.get(c)),
    drops' = drops,
    open' = open,
    broken' = broken,
  }

  action register(c: Context): bool = all {
    phase.get(c) == "foundLent",
    addAndLook(c),
  }

  // The context wakes up. Another one may have been faster, so it does the
  // same again.
  action wake(c: Context): bool = all {
    phase.get(c) == "asleep",
    raised.contains(c),
    addAndLook(c),
  }

  // The reader gives the value back and raises every signal in the list.
  action endReading(c: Context): bool = all {
    phase.get(c) == "reading",
    phase' = phase.set(c, "idle"),
    asked' = asked,
    got' = got,
    place' = "inside",
    listed' = Set(),
    raised' = if (broken == "wakesNobody") raised else raised.union(listed),
    taker' = taker,
    drops' = drops,
    open' = open,
    broken' = broken,
  }

  action giveBack(c: Context): bool = endReading(c)

  // The reader's own code panics while it has the value.
  action failWhileReading(c: Context): bool = endReading(c)

  action dropTaken(c: Context): bool = all {
    phase.get(c) == "idle",
    taker == c,
    phase' = phase,
    asked' = asked,
    got' = got,
    place' = place,
    listed' = listed,
    raised' = raised,
    taker' = NOBODY,
    drops' = drops + 1,
    open' = open,
    broken' = broken,
  }

  // The last owner drops the cell. A context that waits or reads holds on to
  // it.
  action dropCell: bool = all {
    open,
    CONTEXTS.forall(c => phase.get(c) == "idle"),
    phase' = phase,
    asked' = asked,
    got' = got,
    place' = "empty",
    listed' = Set(),
    raised' = raised,
    taker' = taker,
    drops' = if (place == "inside" and broken != "leaksTheValue") drops + 1 else drops,
    open' = false,
    broken' = broken,
  }

  action step = {
    nondet c = CONTEXTS.oneOf()
    any {
      lend(c),
      take(c),
      register(c),
      wake(c),
      giveBack(c),
      failWhileReading(c),
      dropTaken(c),
      dropCell,
    }
  }

  val readers = CONTEXTS.filter(c => phase.get(c) == "reading")
  // One context at a time has the value.
  val oneReaderAtATime = readers.size() == (if (place == "lent") 1 else 0)
  // Whoever sleeps has a wake that has come, or one that will come: the value
  // is lent, and the reader finds the signal in the list.
  val nobodySleepsForEver = CONTEXTS.forall(c =>
    phase.get(c) == "asleep" implies (raised.contains(c) or (place == "lent" and listed.contains(c))))
  // The value is with the cell, with its taker, or dropped, and in one of them.
  val theValueIsInOnePlace =
    (if (place == "empty") 0 else 1) + (if (taker == NOBODY) 0 else 1) + drops == 1
  // The value is taken once.
  val oneTaker = CONTEXTS.filter(c => got.get(c) == "taken").size() <= 1
  val invariant = all {
    oneReaderAtATime,
    nobodySleepsForEver,
    theValueIsInOnePlace,
    oneTaker,
  }

  // The value comes back after B found it lent and before B's signal is in the
  // list. The second look finds it.
  run aValueThatComesBackEarlyIsFoundTest =
    init
      .then(lend("A"))
      .then(lend("B"))
      .then(all { assert(phase.get("B") == "foundLent"), giveBack("A") })
      .then(all { assert(raised == Set()), register("B") })
      .expect(phase.get("B") == "reading")

  // One reader wakes everybody. The one that is slower waits again, and is
  // woken again.
  run aSlowWaiterWaitsAgainTest =
    init
      .then(lend("A"))
      .then(lend("B"))
      .then(register("B"))
      .then(take("C"))
      .then(register("C"))
      .then(giveBack("A"))
      .then(all { assert(raised == Set("B", "C")), wake("B") })
      .then(all { assert(phase.get("B") == "reading"), wake("C") })
      .then(all { assert(phase.get("C") == "asleep" and raised == Set()), giveBack("B") })
      .then(wake("C"))
      .expect(taker == "C" and place == "empty")

  // A reader that fails gives the value back too.
  run aFailedReaderWakesTheOthersTest =
    init
      .then(lend("A"))
      .then(take("B"))
      .then(register("B"))
      .then(failWhileReading("A"))
      .then(wake("B"))
      .then(all { assert(taker == "B"), lend("A") })
      .then(all { assert(got.get("A") == "none"), dropTaken("B") })
      .then(all { assert(drops == 1), dropCell })
      .expect(drops == 1 and not(open))

  // Negative controls

  run bugWakesNobodyTest =
    initWakesNobody
      .then(lend("A"))
      .then(lend("B"))
      .then(register("B"))
      .then(giveBack("A"))
      .expect(not(nobodySleepsForEver) and not(invariant))

  run bugSleepsWithoutLookingTest =
    initSleepsWithoutLooking
      .then(lend("A"))
      .then(lend("B"))
      .then(giveBack("A"))
      .then(register("B"))
      .expect(not(nobodySleepsForEver) and not(invariant))

  run bugLendsTwiceTest =
    initLendsTwice
      .then(lend("A"))
      .then(lend("B"))
      .expect(not(oneReaderAtATime) and not(invariant))

  run bugTakeLeavesTheValueTest =
    initTakeLeavesTheValue
      .then(take("A"))
      .expect(not(theValueIsInOnePlace) and not(invariant))

  run bugLeaksTheValueTest =
    initLeaksTheValue
      .then(dropCell)
      .expect(not(theValueIsInOnePlace) and not(invariant))
}
