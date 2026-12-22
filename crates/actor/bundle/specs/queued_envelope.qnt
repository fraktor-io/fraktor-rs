// The place where the envelope of a message waits in a queue (#95).
//
// A message is one allocation: the count of its handles, a place for one
// envelope, and the payload. An envelope waits in the place of its own
// message, or in a box of its own when the message has another handle. In the
// place it holds the message whose memory it lies in.
//
// Threads hold handles and copy them. A thread that sends one looks at the
// count first and writes the envelope afterwards, and the others go on in
// between. A handle on its way or in a queue cannot be copied, because its
// envelope owns it.
//
// specs/unbounded_queue.qnt lets a new node have any free address. This model
// shows that the address a sender picks is free.
module queued_envelope {
  // Integers, because Apalache is slow on tagged unions.

  // Where a handle is.
  type Stage = int
  pure val Nowhere: Stage = 0
  // A thread has it.
  pure val Held: Stage = 1
  // Its sender has looked at the count, and will write the envelope there.
  pure val ForThePlace: Stage = 2
  pure val ForABox: Stage = 3
  pure val InThePlace: Stage = 4
  pure val InABox: Stage = 5

  pure val HANDLES = 1.to(3)

  type Mode = int
  pure val Normal: Mode = 0
  pure val IgnoreTheCount: Mode = 1
  pure val CountTheHeldOnly: Mode = 2
  pure val AlwaysABox: Mode = 3
  pure val KeepADroppedMessage: Mode = 4
  pure val replayMode = Normal

  type Action =
    | Init
    | Create
    | Copy({ from: int, into: int })
    | Drop({ h: int })
    | Look({ h: int })
    | Write({ h: int })
    | Take({ h: int })
    | Discard({ h: int })

  var lastAction: Action
  var h1: Stage
  var h2: Stage
  var h3: Stage
  // Whose envelope the place holds, or 0.
  var place: int
  // Whether the memory of the message is allocated.
  var alive: bool
  // Whether an envelope went to a box although its message had no other
  // handle (ghost).
  var boxedAlone: bool

  def stage(h: int): Stage = if (h == 1) h1 else if (h == 2) h2 else h3

  pure def one(stage: Stage): int = if (stage == Nowhere) 0 else 1
  pure def oneHeld(stage: Stage): int = if (stage == Held) 1 else 0

  // What a sender reads as the count of handles.
  def count(mode: Mode): int =
    if (mode == CountTheHeldOnly) oneHeld(h1) + oneHeld(h2) + oneHeld(h3) else one(h1) + one(h2) + one(h3)

  action init = all {
    lastAction' = Init,
    h1' = Held,
    h2' = Nowhere,
    h3' = Nowhere,
    place' = 0,
    alive' = true,
    boxedAlone' = false,
  }

  // Moves one handle, and says whose envelope is in the place afterwards.
  action move(h: int, target: Stage, inThePlace: int): bool = all {
    h1' = if (h == 1) target else h1,
    h2' = if (h == 2) target else h2,
    h3' = if (h == 3) target else h3,
    place' = inThePlace,
  }

  // ---- a thread ------------------------------------------------------------

  // The next message, once nobody has a handle on the last one.
  action create = all {
    count(Normal) == 0,
    lastAction' = Create,
    move(1, Held, 0),
    alive' = true,
    boxedAlone' = boxedAlone,
  }

  action copy(from: int, into: int): bool = all {
    stage(from) == Held,
    stage(into) == Nowhere,
    lastAction' = Copy({ from: from, into: into }),
    move(into, Held, place),
    alive' = alive,
    boxedAlone' = boxedAlone,
  }

  action drop(h: int): bool = all {
    stage(h) == Held,
    lastAction' = Drop({ h: h }),
    move(h, Nowhere, place),
    alive' = (count(Normal) > 1),
    boxedAlone' = boxedAlone,
  }

  // ---- a sender ------------------------------------------------------------

  action look(h: int, mode: Mode): bool = {
    val inside = mode == IgnoreTheCount or (count(mode) == 1 and mode != AlwaysABox)
    all {
      stage(h) == Held,
      lastAction' = Look({ h: h }),
      move(h, if (inside) ForThePlace else ForABox, place),
      alive' = alive,
      boxedAlone' = (boxedAlone or (not(inside) and count(Normal) == 1)),
    }
  }

  action write(h: int): bool = all {
    stage(h) == ForThePlace or stage(h) == ForABox,
    lastAction' = Write({ h: h }),
    if (stage(h) == ForThePlace) move(h, InThePlace, h) else move(h, InABox, place),
    alive' = alive,
    boxedAlone' = boxedAlone,
  }

  // ---- the owner of the queue ----------------------------------------------

  def isQueued(h: int): bool = stage(h) == InThePlace or stage(h) == InABox

  def placeWithout(h: int): int = if (stage(h) == InThePlace) 0 else place

  // The consumer takes the envelope out, and has its message.
  action take(h: int): bool = all {
    isQueued(h),
    lastAction' = Take({ h: h }),
    move(h, Held, placeWithout(h)),
    alive' = alive,
    boxedAlone' = boxedAlone,
  }

  // The queue is dropped with the envelope in it.
  action discard(h: int, mode: Mode): bool = all {
    isQueued(h),
    lastAction' = Discard({ h: h }),
    move(h, Nowhere, placeWithout(h)),
    alive' = (count(Normal) > 1 or (mode == KeepADroppedMessage and stage(h) == InThePlace)),
    boxedAlone' = boxedAlone,
  }

  action step = any {
    create,
    {
      nondet h = HANDLES.oneOf()
      any {
        {
          nondet into = HANDLES.oneOf()
          copy(h, into)
        },
        drop(h),
        look(h, replayMode),
        write(h),
        take(h),
        discard(h, replayMode),
      }
    },
  }

  // ---- invariants ----------------------------------------------------------

  def wantsThePlace(h: int): bool = stage(h) == ForThePlace or stage(h) == InThePlace

  // Nobody overwrites an envelope in the place, and nobody finds another one
  // there than the one it put there.
  val oneEnvelopeInThePlace = and {
    HANDLES.forall(h => stage(h) == InThePlace implies place == h),
    not(wantsThePlace(1) and wantsThePlace(2)),
    not(wantsThePlace(1) and wantsThePlace(3)),
    not(wantsThePlace(2) and wantsThePlace(3)),
  }

  // The memory goes with the last handle, also when that one lies inside.
  val aliveWhileAHandleExists = alive iff count(Normal) > 0

  // A message that nobody else holds costs no second allocation.
  val noNeedlessBox = not(boxedAlone)

  val invariant = all {
    oneEnvelopeInThePlace,
    aliveWhileAHandleExists,
    noNeedlessBox,
  }

  // ---- runs ----------------------------------------------------------------

  run theSameMessageWaitsInsideAgainTest =
    init.then(look(1, Normal)).then(write(1)).expect(h1 == InThePlace and invariant)
      .then(take(1)).then(look(1, Normal)).then(write(1))
      .expect(h1 == InThePlace and place == 1 and invariant)

  // The copy is dropped between the look and the write. The envelope goes to
  // the box all the same.
  run aCopyKeepsTheEnvelopeOutsideTest =
    init.then(copy(1, 2)).then(look(1, Normal)).then(drop(2)).then(write(1))
      .expect(h1 == InABox and place == 0 and invariant)
      .then(take(1)).then(look(1, Normal)).then(write(1))
      .expect(h1 == InThePlace and invariant)

  run copiesWaitAtTheSameTimeTest =
    init.then(copy(1, 2)).then(copy(2, 3)).then(look(1, Normal)).then(look(2, Normal)).then(write(2)).then(write(1))
      .then(look(3, Normal)).then(write(3))
      .expect(h1 == InABox and h2 == InABox and h3 == InABox and invariant)
      .then(discard(1, Normal)).then(discard(2, Normal)).then(take(3)).then(look(3, Normal)).then(write(3))
      .expect(h3 == InThePlace and invariant)

  run aDroppedQueueFreesTheMessageInsideTest =
    init.then(look(1, Normal)).then(write(1)).then(discard(1, Normal))
      .expect(not(alive) and place == 0 and invariant)
      .then(create).expect(alive and invariant)

  run ignoreTheCountTest =
    init.then(copy(1, 2)).then(look(1, Normal)).then(write(1)).expect(invariant)
      .then(look(2, IgnoreTheCount)).then(write(2)).then(take(1)).then(look(1, IgnoreTheCount))
      .expect(not(oneEnvelopeInThePlace))

  run countTheHeldOnlyTest =
    init.then(copy(1, 2)).then(look(1, Normal)).then(write(1)).expect(invariant)
      .then(look(2, CountTheHeldOnly)).then(write(2)).then(take(1)).then(look(1, CountTheHeldOnly))
      .expect(not(oneEnvelopeInThePlace))

  run alwaysABoxTest =
    init.expect(invariant)
      .then(look(1, AlwaysABox))
      .expect(not(noNeedlessBox) and h1 == ForABox)

  run keepADroppedMessageTest =
    init.then(look(1, Normal)).then(write(1)).expect(invariant)
      .then(discard(1, KeepADroppedMessage))
      .expect(not(aliveWhileAHandleExists) and alive)
}
