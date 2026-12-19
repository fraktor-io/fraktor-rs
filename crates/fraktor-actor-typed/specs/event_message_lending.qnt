// spec-kind: impl
// How a typed message's envelope lends the message to its readers (#2476).
//
// Pekko v2.0.0's `DeadLetter` and `UnhandledMessage` hold their message as a
// plain reference (`actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564`,
// `Actor.scala:297`), so every subscriber of the same event reads it, at any
// time and at once. A typed message only has to be `Send`, so fraktor cannot
// hand `&T` to two threads at once: a reader (`with_message`) takes the
// message out of its envelope (`CarriedMessage`), reads it with no lock held,
// and puts it back. A reader that finds the message lent out waits, with no
// lock held, until it is back and then reads it; it reads nothing only from
// an empty envelope, as the one an actor publishes after its behavior took
// the message and answered `unhandled`.
//
// Comparing two envelopes (`CarriedMessage::eq`, `ErasedWatchMessage::eq`)
// lends both. Every comparison lends the envelope at the lower address first,
// so two comparisons of the same pair the other way round never each hold an
// envelope the other waits for.
//
// Envelope 0 has the lower address. Readers 1 and 2 read envelope 0, as two
// subscribers of one event. Comparison 3 asks `envelope 0 == envelope 1`,
// comparison 4 asks `envelope 1 == envelope 0`. A waiting reader or
// comparison spins: `lendNext` on an envelope someone else holds changes
// nothing.
module event_message_lending {
  // What a reader has done.
  pure val Idle = 0
  pure val Waiting = 1
  pure val Reading = 2
  pure val ReadSome = 3
  pure val ReadNone = 4
  // The reader's closure panicked; the message went back as it unwound.
  pure val Aborted = 5
  // The reader asked for another type than the message's and read nothing.
  pure val OtherType = 6

  // How far a comparison is: not begun, holding 0, 1 or 2 envelopes, done.
  pure val NotBegun = -1
  pure val Compared = 3
  // The comparison's `PartialEq` panicked; both envelopes went back as it
  // unwound.
  pure val CompareAborted = 4

  pure val Readers = Set(1, 2)
  pure val Comparisons = Set(3, 4)
  pure val Envelopes = Set(0, 1)
  pure val Nobody = 0

  pure def selfOf(c: int): int = if (c == 3) 0 else 1
  pure def otherOf(c: int): int = if (c == 3) 1 else 0
  // The order a comparison lends the two envelopes in: the lower address
  // first.
  pure def lendOrder(c: int): List[int] =
    if (selfOf(c) < otherOf(c)) [selfOf(c), otherOf(c)] else [otherOf(c), selfOf(c)]

  // Whether envelope 0 never had a message.
  var empty: bool
  // Who holds each envelope's message.
  var holder: int -> int
  var phase: int -> int
  var held: int -> int

  action init = all {
    nondet e = Set(true, false).oneOf()
    empty' = e,
    holder' = Envelopes.mapBy(_ => Nobody),
    phase' = Readers.mapBy(_ => Idle),
    held' = Comparisons.mapBy(_ => NotBegun),
  }

  // Starts with envelope 0 full (`full`) or empty.
  action initWith(full: bool): bool = all {
    empty' = not(full),
    holder' = Envelopes.mapBy(_ => Nobody),
    phase' = Readers.mapBy(_ => Idle),
    held' = Comparisons.mapBy(_ => NotBegun),
  }

  // A reader calls `with_message`: it takes the message out, waits for a
  // lent one, and reads nothing from an empty envelope.
  action start(r: int): bool = all {
    phase.get(r) == Idle,
    phase' = phase.set(r, if (empty) ReadNone else if (holder.get(0) == Nobody) Reading else Waiting),
    holder' = if (not(empty) and holder.get(0) == Nobody) holder.set(0, r) else holder,
    empty' = empty,
    held' = held,
  }

  // A reader asks for another type than the message's: it reads nothing at
  // once, even while the message is lent out, as the envelope knows the
  // type of its message without lending it.
  action startOther(r: int): bool = all {
    phase.get(r) == Idle,
    phase' = phase.set(r, OtherType),
    holder' = holder,
    empty' = empty,
    held' = held,
  }

  // A waiting reader takes the message once it is back.
  action resume(r: int): bool = all {
    phase.get(r) == Waiting,
    holder.get(0) == Nobody,
    phase' = phase.set(r, Reading),
    holder' = holder.set(0, r),
    empty' = empty,
    held' = held,
  }

  // A reader's closure returns, and the message goes back.
  action finish(r: int): bool = all {
    phase.get(r) == Reading,
    phase' = phase.set(r, ReadSome),
    holder' = holder.set(0, Nobody),
    empty' = empty,
    held' = held,
  }

  // A reader's closure panics, and the message goes back as the lent message
  // is dropped while the panic unwinds.
  action abort(r: int): bool = all {
    phase.get(r) == Reading,
    phase' = phase.set(r, Aborted),
    holder' = holder.set(0, Nobody),
    empty' = empty,
    held' = held,
  }

  // A comparison starts.
  action begin(c: int): bool = all {
    held.get(c) == NotBegun,
    held' = held.set(c, 0),
    holder' = holder,
    phase' = phase,
    empty' = empty,
  }

  // A comparison lends the next envelope in its order, or spins while
  // someone else holds it.
  action lendNext(c: int): bool = all {
    0 <= held.get(c) and held.get(c) < 2,
    val e = lendOrder(c)[held.get(c)]
    val free = holder.get(e) == Nobody
    all {
      holder' = if (free) holder.set(e, c) else holder,
      held' = if (free) held.set(c, held.get(c) + 1) else held,
    },
    phase' = phase,
    empty' = empty,
  }

  // A comparison holding both envelopes compares and puts both back.
  action compare(c: int): bool = all {
    held.get(c) == 2,
    holder' = Envelopes.mapBy(e => if (holder.get(e) == c) Nobody else holder.get(e)),
    held' = held.set(c, Compared),
    phase' = phase,
    empty' = empty,
  }

  // A comparison's `PartialEq` panics, and both lent messages go back as the
  // panic unwinds.
  action compareAbort(c: int): bool = all {
    held.get(c) == 2,
    holder' = Envelopes.mapBy(e => if (holder.get(e) == c) Nobody else holder.get(e)),
    held' = held.set(c, CompareAborted),
    phase' = phase,
    empty' = empty,
  }

  action step = any {
    nondet r = Readers.oneOf()
    any { start(r), startOther(r), resume(r), finish(r), abort(r) },
    nondet c = Comparisons.oneOf()
    any { all { not(empty), begin(c) }, lendNext(c), compare(c), compareAbort(c) },
  }

  // A reader reads nothing only from an empty envelope: a lent message is
  // waited for, not missed.
  val readsWhileLent = Readers.forall(r => phase.get(r) == ReadNone implies empty)
  // A reader holds the message exactly while it reads it.
  val readerHoldsWhileReading = Readers.forall(r => (phase.get(r) == Reading) == (holder.get(0) == r))
  // A comparison holds the envelopes it has lent.
  val comparisonHoldsWhatItLent = Comparisons.forall(c =>
    0.to(1).forall(i => (0 <= held.get(c) and i < held.get(c) and held.get(c) <= 2) implies holder.get(lendOrder(c)[i]) == c))
  // A comparison that has compared, or whose `PartialEq` panicked, holds no
  // envelope.
  val doneComparisonHoldsNothing = Comparisons.forall(c =>
    held.get(c) >= Compared implies Envelopes.forall(e => holder.get(e) != c))
  // Two comparisons never each hold an envelope the other waits for.
  def waitsFor(c: int): int = lendOrder(c)[held.get(c)]
  val noCrossedComparisons = not(Comparisons.forall(c => held.get(c) == 1 and holder.get(waitsFor(c)) != Nobody
    and holder.get(waitsFor(c)) != c and Comparisons.contains(holder.get(waitsFor(c)))))
  val invariant = readsWhileLent and readerHoldsWhileReading and comparisonHoldsWhatItLent
    and doneComparisonHoldsNothing and noCrossedComparisons

  // A second reader waits for the message the first one is reading and
  // reads it once the first one is done.
  run secondReaderWaitsTest =
    initWith(true)
      .then(start(1))
      .then(start(2))
      .then(finish(1))
      .then(resume(2))
      .then(finish(2))
      .expect(phase.get(1) == ReadSome and phase.get(2) == ReadSome and holder.get(0) == Nobody)

  // The second reader starts while the first one reads.
  run secondReaderStartsTest =
    initWith(true)
      .then(start(1))
      .then(start(2))
      .expect(phase.get(2) == Waiting)

  // The first reader's closure panics while the second one waits; the
  // message goes back, and the second reader reads it.
  run readerPanicsTest =
    initWith(true)
      .then(start(1))
      .then(start(2))
      .then(abort(1))
      .then(resume(2))
      .then(finish(2))
      .expect(phase.get(1) == Aborted and phase.get(2) == ReadSome and holder.get(0) == Nobody)

  // A reader's closure panics, and the message is back in the envelope.
  run readerPanicsAloneTest =
    initWith(true)
      .then(start(1))
      .then(abort(1))
      .expect(phase.get(1) == Aborted and holder.get(0) == Nobody)

  // A reader that asks for another type while the message is lent out reads
  // nothing at once instead of waiting.
  run otherTypeWhileLentTest =
    initWith(true)
      .then(start(1))
      .then(startOther(2))
      .then(finish(1))
      .expect(phase.get(1) == ReadSome and phase.get(2) == OtherType)

  // A comparison panics while a reader waits for envelope 0; both envelopes
  // go back, and the reader reads.
  run comparisonPanicsTest =
    initWith(true)
      .then(begin(3))
      .then(lendNext(3))
      .then(lendNext(3))
      .then(start(1))
      .then(compareAbort(3))
      .then(resume(1))
      .then(finish(1))
      .expect(held.get(3) == CompareAborted and phase.get(1) == ReadSome and holder.get(0) == Nobody and holder.get(1) == Nobody)

  // A comparison panics, and both envelopes are back.
  run comparisonPanicsAloneTest =
    initWith(true)
      .then(begin(3))
      .then(lendNext(3))
      .then(lendNext(3))
      .then(compareAbort(3))
      .expect(held.get(3) == CompareAborted and holder.get(0) == Nobody and holder.get(1) == Nobody)

  // Both readers read nothing from an empty envelope, at once.
  run emptyEnvelopeTest =
    initWith(false)
      .then(start(1))
      .then(start(2))
      .expect(phase.get(1) == ReadNone and phase.get(2) == ReadNone)

  // While a reader holds envelope 0, `0 == 1` and `1 == 0` both wait for
  // envelope 0, and neither takes envelope 1.
  run crossedComparisonsTest =
    initWith(true)
      .then(start(1))
      .then(begin(3))
      .then(lendNext(3))
      .then(begin(4))
      .then(lendNext(4))
      .expect(held.get(3) == 0 and held.get(4) == 0 and holder.get(1) == Nobody)

  // `1 == 0` waits for the reader, takes both envelopes, and `0 == 1`, begun
  // while `1 == 0` compares, waits for it and then compares too.
  run crossedComparisonsFinishTest =
    initWith(true)
      .then(start(1))
      .then(begin(4))
      .then(lendNext(4))
      .then(finish(1))
      .then(lendNext(4))
      .then(lendNext(4))
      .then(begin(3))
      .then(lendNext(3))
      .then(compare(4))
      .then(lendNext(3))
      .then(lendNext(3))
      .then(compare(3))
      .expect(held.get(3) == Compared and held.get(4) == Compared and holder.get(0) == Nobody and holder.get(1) == Nobody)
}
