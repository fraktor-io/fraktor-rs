// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The callsites that the `tracing` logger makes while it runs
// (`crates/actor/adaptor-std/src/tracing_callsites/runtime_callsite.rs`)
// (#1219, #2535).
//
// Pekko logs through SLF4J, whose loggers need no registration, so the table,
// its limits, and the interest are Rust-specific and have no upstream
// counterpart (`Slf4jLogger.scala` picks a logger by name for each event).
//
// Five shapes of event. Shapes 2, 3 and 4 differ from shape 1 in one part each:
// the level, the field list, the target. Shape 5 has longer names than one
// callsite may leak. The table has room for `CAP` more shapes; the replay
// fills the real one up to there first. Callsite 0 stands for the fallback
// callsite of the level.
//
// The table's lock covers the look-up and the insertion, so they are one
// action. The registration with `tracing` runs after the lock is let go, so
// `step` has it as an action of its own.
//
// Rust-specific transitions:
//   (1) in-flight : a callsite that is in the table and not registered yet,
//       which another thread may already log through.
//   (2) Drop : a callsite is leaked, so nothing is ever dropped.
//   (3) re-entry : the subscriber runs with none of the file's locks held.
//       `tracing` holds its own list of subscribers meanwhile.
// `runtime_callsite_test` covers threads that ask for one shape at once, an
// event through a callsite that is not registered yet, a subscriber that
// panics or asks for the fallbacks while one is registered, and that each
// callsite is registered once.
//
// Broken modes (negative controls):
//   MakeEachTime : an event makes a callsite even when its shape has one
//   MixLevels    : the table does not tell the levels apart
//   NoLimit      : a full table takes another shape
//   LeakLong     : a shape over the byte limit gets a callsite
//   StayUnasked  : a new callsite never learns what the subscriber wants
//   StartNever   : (1) a callsite drops its events until it is registered
module std_tracing_callsites {
  type Mode = Fixed | MakeEachTime | MixLevels | NoLimit | LeakLong | StayUnasked | StartNever

  // What a subscriber answers for a callsite. `Sometimes` asks it for each event.
  type Interest = Never | Sometimes | Always

  type Callsite = { shape: int, interest: Interest, registered: bool }

  type State = {
    made: List[Callsite],
    wanted: Interest,
    // The shape of the last event, its callsite, and the shape the subscriber
    // saw: 0 for the fallback's, -1 when it saw none.
    last: int,
    used: int,
    seen: int,
    // How often the subscriber was asked about an event.
    asked: int,
  }

  pure val SHAPES = Set(1, 2, 3, 4, 5)
  pure val LONG = 5
  pure val CAP = 2

  var mode: Mode
  var s: State

  action initIn(m: Mode): bool = all {
    mode' = m,
    s' = { made: [], wanted: Sometimes, last: 0, used: -1, seen: -1, asked: 0 },
  }
  action init = initIn(Fixed)

  pure def sameKey(m: Mode, a: int, b: int): bool =
    a == b or (m == MixLevels and Set(a, b) == Set(1, 2))

  // The number of the callsite of `shape`, or 0.
  pure def find(m: Mode, st: State, shape: int): int =
    st.made.indices().filter(i => sameKey(m, st.made[i].shape, shape))
      .fold(0, (found, i) => if (found == 0 or i + 1 < found) i + 1 else found)

  // Looks `shape` up and puts a new callsite in the table when it has none and
  // there is room. Returns the state with the callsite to use in `used`.
  pure def lookUp(m: Mode, before: State, shape: int): State = {
    val st = { ...before, last: shape }
    val known = find(m, st, shape)
    if (shape == LONG and m != LeakLong) { ...st, used: 0 }
    else if (known > 0 and m != MakeEachTime) { ...st, used: known }
    else if (st.made.length() >= CAP and m != NoLimit) { ...st, used: 0 }
    else {
      val start = if (m == StartNever) Never else Sometimes
      { ...st, made: st.made.append({ shape: shape, interest: start, registered: false }),
        used: st.made.length() + 1 }
    }
  }

  pure def registered(m: Mode, st: State, number: int): State = {
    val old = st.made[number - 1]
    val interest = if (m == StayUnasked) old.interest else st.wanted
    { ...st, made: st.made.replaceAt(number - 1, { ...old, interest: interest, registered: true }) }
  }

  // Sends an event through the callsite in `used`. The fallback is registered
  // before it is handed out.
  pure def dispatched(st: State): State = {
    val interest = if (st.used == 0) st.wanted else st.made[st.used - 1].interest
    val delivered = interest == Always or (interest == Sometimes and st.wanted != Never)
    { ...st,
      asked: st.asked + (if (interest == Sometimes) 1 else 0),
      seen: if (not(delivered)) -1 else if (st.used == 0) 0 else st.made[st.used - 1].shape }
  }

  pure def answered(m: Mode, st: State, wanted: Interest): State = {
    ...st, wanted: wanted,
    made: st.made.foldl([], (done, c) => done.append(
      if (c.registered and m != StayUnasked) { ...c, interest: wanted } else c)),
  }

  // Another thread may run between these two.
  action log(shape: int): bool = all {
    s.asked < 12, s.made.length() < 5,
    s' = dispatched(lookUp(mode, s, shape)),
    mode' = mode,
  }
  action register(number: int): bool = all {
    number <= s.made.length(),
    if (number <= s.made.length()) not(s.made[number - 1].registered) else false,
    s' = if (number <= s.made.length()) registered(mode, s, number) else s,
    mode' = mode,
  }
  action want(wanted: Interest): bool = all { s' = answered(mode, s, wanted), mode' = mode }

  action step = any {
    nondet shape = SHAPES.oneOf()
    log(shape),
    nondet number = 1.to(CAP).oneOf()
    register(number),
    nondet wanted = Set(Never, Sometimes, Always).oneOf()
    want(wanted),
  }

  // One callsite for each shape.
  val oneEach = s.made.indices().forall(i => s.made.indices().forall(j =>
    s.made[i].shape == s.made[j].shape implies i == j))
  val bounded = s.made.length() <= CAP
  val shortOnly = s.made.indices().forall(i => s.made[i].shape != LONG)
  // An event goes out as its own shape or through the fallback.
  val ownShape = s.seen <= 0 or s.seen == s.last
  // A registered callsite knows what the subscriber wants.
  val upToDate = s.made.indices().forall(i => s.made[i].registered implies s.made[i].interest == s.wanted)
  // A callsite that is not registered asks the subscriber, so no event is lost.
  val asksUntilRegistered = s.made.indices().forall(i =>
    not(s.made[i].registered) implies s.made[i].interest == Sometimes)

  val invariant = all { oneEach, bounded, shortOnly, ownShape, upToDate, asksUntilRegistered }

  run sharesOneCallsiteTest =
    init.then(log(1)).then(register(1)).then(log(1))
      .expect(s.made.length() == 1 and s.used == 1 and s.seen == 1 and invariant)

  run keepsShapesApartTest =
    init.then(log(1)).then(log(2)).expect(s.used == 2 and s.seen == 2 and invariant)

  run fullTableUsesTheFallbackTest =
    init.then(log(1)).then(log(2)).then(log(3)).expect(s.used == 0 and s.seen == 0 and invariant)
      .then(log(2)).expect(s.used == 2 and invariant)

  run longShapeUsesTheFallbackTest =
    init.then(log(5)).expect(s.used == 0 and s.made.length() == 0 and invariant)

  run unregisteredCallsiteDeliversTest =
    init.then(want(Always)).then(log(1)).expect(s.seen == 1 and s.asked == 1 and invariant)
      .then(register(1)).then(log(1)).expect(s.seen == 1 and s.asked == 1 and invariant)

  run unwantedEventsAreNotSentTest =
    init.then(log(1)).then(register(1)).then(want(Never)).then(log(1))
      .expect(s.seen == -1 and s.asked == 1 and invariant)

  // Negative controls

  run makeEachTimeViolatesTest =
    initIn(MakeEachTime).then(log(1)).then(log(1)).expect(s.used == 2 and not(oneEach) and not(invariant))

  run mixLevelsViolatesTest =
    initIn(MixLevels).then(log(1)).then(log(2)).expect(s.seen == 1 and not(ownShape) and not(invariant))

  run noLimitViolatesTest =
    initIn(NoLimit).then(log(1)).then(log(2)).then(log(3)).expect(not(bounded) and not(invariant))

  run leakLongViolatesTest =
    initIn(LeakLong).then(log(5)).expect(not(shortOnly) and not(invariant))

  run stayUnaskedViolatesTest =
    initIn(StayUnasked).then(want(Always)).then(log(1)).then(register(1))
      .expect(not(upToDate) and not(invariant))

  run startNeverViolatesTest =
    initIn(StartNever).then(log(1)).expect(s.seen == -1 and not(asksUntilRegistered) and not(invariant))
}

// The replay makes and registers a callsite in one step, as one call does.
// Between the two no other thread runs, so the replay has no `StartNever`.
// `quint verify` checks the invariants on the steps of the module above, which
// keeps the two apart. The replay checks them on its own walks, which take the
// same functions in another order.
module std_tracing_callsites_replay {
  import std_tracing_callsites.*

  action start = initIn(Fixed)
  action startMakeEachTime = initIn(MakeEachTime)
  action startMixLevels = initIn(MixLevels)
  action startNoLimit = initIn(NoLimit)
  action startLeakLong = initIn(LeakLong)
  action startStayUnasked = initIn(StayUnasked)

  pure def settled(m: Mode, st: State): State =
    if (st.used > 0 and st.used <= st.made.length())
      if (not(st.made[st.used - 1].registered)) registered(m, st, st.used) else st
    else st

  action send(shape: int): bool = all {
    s.made.length() < 5,
    s' = dispatched(settled(mode, lookUp(mode, s, shape))),
    mode' = mode,
  }
  action base = send(1)
  action otherLevel = send(2)
  action otherFields = send(3)
  action otherTarget = send(4)
  action longNames = send(5)
  action wantNever = want(Never)
  action wantSometimes = want(Sometimes)
  action wantAlways = want(Always)

  action replayStep = any {
    base, otherLevel, otherFields, otherTarget, longNames, wantNever, wantSometimes, wantAlways,
  }
}
