// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The kernel's slot that takes one value, once, and that nobody waits for
// (#2535): `SetOnce` (crates/actor/kernel/src/kernel/sync/set_once.rs).
//
// Pekko v2.0.0 has no such type. The nearest it has is an `AtomicReference`
// that one compare-and-set fills, in
// actor/src/main/scala/org/apache/pekko/actor/:
// - `CoordinatedShutdown.scala`: `runStarted` starts as `None` (:533), the
//   first `run` puts its reason there (:716), and `shutdownReason` reads it
//   (:682).
// - `LightArrayRevolverScheduler.scala`: the first `stop` puts its promise
//   into `stopped` (:258), and one that comes second goes on without it.
// The slot keeps their rule: the first caller wins, and nobody waits.
//
// Changed on purpose: a put that comes second hands its value back, and the
// slot drops the value it keeps when it goes itself. The JVM's garbage
// collector does both for Pekko. In Rust a value has one owner at a time and
// is dropped once, so the model follows each value to its end.
//
// The slot takes the place of `spin::Once` in the kernel. `spin::Once` makes
// the value inside the slot: a context that comes while another one makes its
// value spins until that one is done, and once a maker has panicked, every
// later `call_once` panics too. Here the value is finished before the put, so
// the model has a maker that is not done yet and a maker that fails, and
// neither of them holds up a put or a look.
//
// Every step is one call of the real slot, or the making of one value. A put
// is one compare-and-set and a look is one read, so two calls at the same time
// are the same as one after the other. A maker that uses the slot itself needs
// no step of its own: the slot does not know who calls it, so that is one of
// the orders of two contexts.
//
// That a context which sees the pointer also sees the finished value depends
// on the memory orders, which a model does not have. loom checks them
// (tools/kernel-loom-tests/src/set_once.rs).
module set_once {
  type Context = str
  // A value is named by the order in which it was finished, from 1.
  type Value = int

  pure val CONTEXTS = Set("A", "B")
  pure val NO_VALUE = 0
  pure val MAX_VALUES = 4
  pure val VALUES = 1.to(MAX_VALUES)

  // The contexts that are making a value to put.
  var making: Set[Context]
  // The contexts whose put waits for another context. There are none.
  var waiting: Set[Context]
  // How many values are finished.
  var finished: int
  // The value that the slot keeps.
  var kept: Value
  // The value that each context got back and has not dropped yet.
  var handedBack: Context -> Value
  // What each context saw when it last looked.
  var seen: Context -> Value
  // How often each value was dropped.
  var drops: Value -> int
  // Whether the slot is still there.
  var open: bool
  // The value that was put first. Only the properties read it.
  var first: Value

  action init = all {
    making' = Set(),
    waiting' = Set(),
    finished' = 0,
    kept' = NO_VALUE,
    handedBack' = CONTEXTS.mapBy(_ => NO_VALUE),
    seen' = CONTEXTS.mapBy(_ => NO_VALUE),
    drops' = VALUES.mapBy(_ => 0),
    open' = true,
    first' = NO_VALUE,
  }

  // A context begins to make a value. It holds on to the slot from here on.
  action beginMaking(c: Context): bool = all {
    open,
    not(making.contains(c)),
    handedBack.get(c) == NO_VALUE,
    finished + making.size() < MAX_VALUES,
    making' = making.union(Set(c)),
    waiting' = waiting,
    finished' = finished,
    kept' = kept,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops,
    open' = open,
    first' = first,
  }

  // The making panics, so there is no value, and no put.
  action failMaking(c: Context): bool = all {
    making.contains(c),
    making' = making.exclude(Set(c)),
    waiting' = waiting,
    finished' = finished,
    kept' = kept,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops,
    open' = open,
    first' = first,
  }

  // The context finishes its value and puts it, whatever the other context is
  // doing. The slot takes the value when it is empty, and hands it back when
  // it is not.
  action putValue(c: Context): bool = {
    val value = finished + 1
    val taken = kept == NO_VALUE
    all {
      making.contains(c),
      making' = making.exclude(Set(c)),
      waiting' = waiting,
      finished' = value,
      kept' = if (taken) value else kept,
      handedBack' = if (taken) handedBack else handedBack.set(c, value),
      seen' = seen,
      drops' = drops,
      open' = open,
      first' = if (first == NO_VALUE) value else first,
    }
  }

  action look(c: Context): bool = all {
    open,
    not(making.contains(c)),
    making' = making,
    waiting' = waiting,
    finished' = finished,
    kept' = kept,
    handedBack' = handedBack,
    seen' = seen.set(c, kept),
    drops' = drops,
    open' = open,
    first' = first,
  }

  action dropHandedBack(c: Context): bool = all {
    handedBack.get(c) != NO_VALUE,
    making' = making,
    waiting' = waiting,
    finished' = finished,
    kept' = kept,
    handedBack' = handedBack.set(c, NO_VALUE),
    seen' = seen,
    drops' = drops.setBy(handedBack.get(c), n => n + 1),
    open' = open,
    first' = first,
  }

  // The last owner drops the slot, set or not. A context that is making a
  // value still holds on to it.
  action dropSlot: bool = all {
    open,
    making == Set(),
    making' = making,
    waiting' = waiting,
    finished' = finished,
    kept' = NO_VALUE,
    handedBack' = handedBack,
    seen' = seen,
    drops' = if (kept == NO_VALUE) drops else drops.setBy(kept, n => n + 1),
    open' = false,
    first' = first,
  }

  action step = {
    nondet c = CONTEXTS.oneOf()
    any {
      beginMaking(c),
      failMaking(c),
      putValue(c),
      look(c),
      dropHandedBack(c),
      dropSlot,
    }
  }

  // The slot keeps the value that was put first until it goes itself.
  val theFirstValueStays = kept == (if (open) first else NO_VALUE)
  // A finished value is in the slot, with the context that got it back, or
  // dropped, and in one of them only.
  def places(v: Value): int =
    (if (kept == v) 1 else 0) + CONTEXTS.filter(c => handedBack.get(c) == v).size() + drops.get(v)
  val everyValueIsInOnePlace = VALUES.forall(v => places(v) == (if (v <= finished) 1 else 0))
  // Nobody sees a value that lost.
  val aLookSeesTheFirstValueOrNone = CONTEXTS.forall(c => seen.get(c) == NO_VALUE or seen.get(c) == first)
  val nobodyWaits = waiting == Set()
  val invariant = all {
    theFirstValueStays,
    everyValueIsInOnePlace,
    aLookSeesTheFirstValueOrNone,
    nobodyWaits,
  }

  // Both contexts make a value at the same time. The one that is done first
  // wins, though it began last, and the other one gets its value back.
  run theFirstPutWinsTest =
    init
      .then(beginMaking("A"))
      .then(beginMaking("B"))
      .then(putValue("B"))
      .then(all { assert(kept == 1 and waiting == Set()), putValue("A") })
      .then(all { assert(kept == 1 and handedBack.get("A") == 2), look("A") })
      .then(all { assert(seen.get("A") == 1), dropHandedBack("A") })
      .then(all { assert(drops.get(1) == 0 and drops.get(2) == 1), dropSlot })
      .expect(drops.get(1) == 1 and drops.get(2) == 1 and kept == NO_VALUE)

  // A maker that panics leaves the slot as it was, for the next put.
  run aFailedMakerLeavesTheSlotUsableTest =
    init
      .then(beginMaking("A"))
      .then(failMaking("A"))
      .then(look("A"))
      .then(all { assert(seen.get("A") == NO_VALUE), beginMaking("B") })
      .then(putValue("B"))
      .then(look("A"))
      .expect(seen.get("A") == 1 and first == 1)

  // A slot that nobody set drops nothing.
  run anEmptySlotDropsNothingTest =
    init
      .then(dropSlot)
      .expect(VALUES.forall(v => drops.get(v) == 0) and not(open))

  // Negative-control bug actions (not wired into `step`).
  // `spin::Once`: the put waits while another context makes its value.
  action putBugWaitsForAMaker(c: Context): bool = all {
    making.contains(c),
    making.exclude(Set(c)) != Set(),
    making' = making,
    waiting' = waiting.union(Set(c)),
    finished' = finished,
    kept' = kept,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops,
    open' = open,
    first' = first,
  }

  // The put stores its value without a look at what the slot has.
  action putBugReplacesTheValue(c: Context): bool = all {
    making.contains(c),
    kept != NO_VALUE,
    making' = making.exclude(Set(c)),
    waiting' = waiting,
    finished' = finished + 1,
    kept' = finished + 1,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops.setBy(kept, n => n + 1),
    open' = open,
    first' = first,
  }

  // The put that comes second loses its value without dropping it.
  action putBugLeaksTheValue(c: Context): bool = all {
    making.contains(c),
    kept != NO_VALUE,
    making' = making.exclude(Set(c)),
    waiting' = waiting,
    finished' = finished + 1,
    kept' = kept,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops,
    open' = open,
    first' = first,
  }

  // The slot goes without dropping the value it keeps.
  action dropSlotBugLeaksTheValue: bool = all {
    open,
    making == Set(),
    kept != NO_VALUE,
    making' = making,
    waiting' = waiting,
    finished' = finished,
    kept' = NO_VALUE,
    handedBack' = handedBack,
    seen' = seen,
    drops' = drops,
    open' = false,
    first' = first,
  }

  // The context keeps a look at the value it got back, as if it had won.
  action putBugLosesAndSeesItsOwnValue(c: Context): bool = all {
    making.contains(c),
    kept != NO_VALUE,
    making' = making.exclude(Set(c)),
    waiting' = waiting,
    finished' = finished + 1,
    kept' = kept,
    handedBack' = handedBack.set(c, finished + 1),
    seen' = seen.set(c, finished + 1),
    drops' = drops,
    open' = open,
    first' = first,
  }

  run bugPutWaitsForAMakerTest =
    init
      .then(beginMaking("A"))
      .then(beginMaking("B"))
      .then(putBugWaitsForAMaker("B"))
      .expect(not(nobodyWaits) and not(invariant))

  run bugPutReplacesTheValueTest =
    init
      .then(beginMaking("A"))
      .then(putValue("A"))
      .then(beginMaking("B"))
      .then(putBugReplacesTheValue("B"))
      .expect(not(theFirstValueStays) and not(invariant))

  run bugPutLeaksTheValueTest =
    init
      .then(beginMaking("A"))
      .then(putValue("A"))
      .then(beginMaking("B"))
      .then(putBugLeaksTheValue("B"))
      .expect(not(everyValueIsInOnePlace) and not(invariant))

  run bugSlotLeaksTheValueTest =
    init
      .then(beginMaking("A"))
      .then(putValue("A"))
      .then(dropSlotBugLeaksTheValue)
      .expect(not(everyValueIsInOnePlace) and not(invariant))

  run bugLoserSeesItsOwnValueTest =
    init
      .then(beginMaking("A"))
      .then(putValue("A"))
      .then(beginMaking("B"))
      .then(putBugLosesAndSeesItsOwnValue("B"))
      .expect(not(aLookSeesTheFirstValueOrNone) and not(invariant))
}
