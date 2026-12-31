// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The kernel's lock that its holder can take again and that other contexts
// sleep on, for as long as it takes or for a limit (#2535): `ReentrantCell`
// (crates/actor/kernel/src/kernel/sync/reentrant_cell.rs).
//
// Pekko v2.0.0 uses Java's `ReentrantLock`, or the monitor of an object, in
// the places that this lock stands for:
// - actor/src/main/scala/org/apache/pekko/util/LockUtil.scala:24-133: the
//   operations of `Switch` synchronize on the switch, and the code they run
//   may call the switch again.
// - .../util/BoundedBlockingQueue.scala:46: `new ReentrantLock(false)`, which
//   `put` and `take` give up while they wait for a condition (:52-84).
// - .../event/Logging.scala:51: `guard`, around `setLogLevel` (:71-88) and
//   the other changes of the loggers (:104-109, :156-161).
// - .../actor/RepointableActorRef.scala:214: the lock of `UnstartedCell`,
//   which `sendMessage` takes with a limit (:268) and the rest without one
//   (:293, :320).
// - testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:314:
//   `ctdLock.tryLock(50, TimeUnit.MILLISECONDS)`.
// How such a lock lets a context wait is the JVM's own work, and Pekko has no
// source for it. The line, the signals and the raises below are fraktor's. The
// rules kept are the ones Pekko's callers rely on: one holder at a time, its
// holder enters again at once, a lock that is given back lets a waiting context
// go on, a wait with a limit ends without the lock, and a context that comes
// while the lock is free may take it before one that waits
// (`new ReentrantLock(false)`).
//
// One rule has no counterpart, because the JVM can tell every thread from every
// other one: a context that the host does not vouch for
// (`ExecutionHost::unique_context_id`) counts as another one than the holder,
// whatever name the host gives it (`ExecutionHost::context_id`, #3866). Two of
// them never hold the lock together, and none enters again
// (docs/pekko-differences: 1282, 1767-no-std-reentry,
// 2535-no-std-logging-guard-reentry).
//
// Every step is one closed section of the lock inside the cell, one raise of a
// signal, or both a wait's end and the look at the lock that follows it. The
// two parts of the last kind belong together: a raise that comes between them
// stays, and only makes the context look once more.
//
// The holder reaches the value behind the lock by a borrow: many shared ones at a
// time, or one exclusive one (#2871). Scala has no borrows. Pekko's callers read and
// change the queue directly while they hold the lock (BoundedBlockingQueue.scala:56-57,
// :72-73), and `notFull.await()` (:60) gives the lock up at every level. A borrow that
// would alias another one, and a suspension beside a live borrow, are refused with a
// panic. A borrow keeps the level that it came from, as the borrow checker sees to, so
// no context leaves or suspends its last level beside a borrow.
//
// (c) Correspondence with the production code:
//
//   State variable | Production state
//   ---------------+-----------------------------------------------------------
//   holder, depth  | `Holder.context` and `Holder.depth`
//   place          | The place of a context's signal in `Holder.waiting`, from one; 0 for none
//   levels         | The `Entered`s a context has, by its own account
//   suspended      | `Suspended.levels`
//   doing          | "refused": between the first try and the first look of a wait;
//                  | "asleep": in `WakeSignal::wait`; "raising": between the closed
//                  | section that freed the lock and `WakeSignal::notify`; "out": none
//   limited        | The call is `enter_within`, not `enter`
//   raised         | Whose signals in the line are raised and not lowered yet
//   raising        | Whose signal a context is about to raise
//   answer         | What the last call that takes the lock, borrows or suspends told
//   readers        | `ReentrantCell.borrows` while it is above 0, else 0
//   writer         | `ReentrantCell.borrows` is -1
//   seen           | What a user of the cell sees: the state of `reentrant_lock_rules`
//
//   Action               | Production code step
//   ---------------------+-----------------------------------------------------
//   enter, resume        | `try_take`, the first try of `enter`, `enter_within`, `enter_as` and
//                        | `Suspended::resume`
//   stand                | The first `Place::look`, with or without time left
//   wake, timeOut,       | `WakeSignal::wait` ends by a raise, by the end of the limit, or by the
//   lookUnasked          | longest sleep, and `Place::look` follows
//   breakOff             | `WakeSignal::wait` unwinds: `Place` drops
//   leave, unwind        | `Entered` drops: at the end of a section, or while it unwinds
//   suspend              | `Entered::suspend`, which unwinds beside a live borrow
//   borrowShared         | `Entered::borrow_ref`, with or without its panic
//   borrowExclusive      | `Entered::borrow`, with or without its panic
//   returnShared         | `BorrowedRef` drops
//   returnExclusive      | `Borrowed` drops
//   raise                | `WakeSignal::notify`
//
// (a) Negative controls: each `bug...` action is a mistake that breaks a part of
//     `invariant`, as the `...IsFoundTest` run named after it shows. Every part
//     is broken by one of them. The model keeps the contract `reentrant_lock_rules`.
// (b) Reachability: the `saw...` values, for `quint run --witnesses`.
//
// `quint verify` checks `reentrant_lock_induction`, at the end of this file. It
// starts from every state that keeps the promises and takes one step, so it
// covers traces of any length.
//
// (d) Bounds, and what this model does not cover:
//   - 3 contexts, one with a proof and up to 2 levels, and two without. Three are
//     enough for a holder, a waiting context that goes away, and one that waits
//     behind it. A fourth one could still be on its way with a raise for the one
//     that went away. Such a raise (`LATE`) changes neither the lock nor the line.
//   - A context without a proof does not come again while it holds the lock: it
//     would wait for itself, and the trace would end there.
//   - Up to 2 shared borrows live together. The panic at `isize::MAX` is out of reach.
//   - Between `suspend` and `resume` a context does nothing with the cell. A unit
//     test drops the `Suspended` in an unwind.
//   - Pekko's queue lets an interrupt end the wait for its lock
//     (`lockInterruptibly`, BoundedBlockingQueue.scala:52, :69). An execution host
//     has no interrupts, so a wait has no such end here.
//   - The host can let every caller sleep. Unit tests of the cell cover the one
//     that cannot.
//   - A wait to take the lock back does not unwind here (`breakOff`); a unit
//     test covers it.
//   - Which value a borrow sees belongs to the memory orders, which a model does
//     not have. loom checks them (tools/kernel-loom-tests/src/reentrant_wait.rs).
module reentrant_lock {
  import reentrant_lock_rules as contract from "../boundary/reentrant_lock_rules"

  type Context = str

  pure val CONTEXTS = Set("A", "B", "C")
  // The host does not vouch for these two. It may name them all the same, even as it
  // names "A", so the lock must not go by the name.
  pure val UNNAMED = Set("B", "C")
  pure val NOBODY = ""
  // Where a raise goes whose signal nobody sleeps on any more.
  pure val LATE = "late"
  pure val MAX_LEVELS = 2
  pure val MAX_READERS = 2
  pure val DOINGS = Set("out", "refused", "asleep", "raising")
  // The answers of a call that ended without the lock, or of none.
  pure val WITHOUT_THE_LOCK = Set("", "gave up", "broke off")
  pure val ANSWERS = WITHOUT_THE_LOCK.union(Set("entered", "borrowed", "borrow refused", "suspend refused"))

  type State = {
    holder: Context,
    depth: int,
    place: Context -> int,
    levels: Context -> int,
    suspended: Context -> int,
    doing: Context -> str,
    limited: Set[Context],
    raised: Set[Context],
    raising: Context -> Context,
    answer: Context -> str,
    readers: int,
    writer: bool,
  }

  var s: State
  var seen: contract::Contract

  pure val fresh: State = {
    holder: NOBODY,
    depth: 0,
    place: CONTEXTS.mapBy(_ => 0),
    levels: CONTEXTS.mapBy(_ => 0),
    suspended: CONTEXTS.mapBy(_ => 0),
    doing: CONTEXTS.mapBy(_ => "out"),
    limited: Set(),
    raised: Set(),
    raising: CONTEXTS.mapBy(_ => NOBODY),
    answer: CONTEXTS.mapBy(_ => ""),
    readers: 0,
    writer: false,
  }

  action init = all { s' = fresh, seen' = contract::fresh(CONTEXTS) }

  pure def isInLine(st: State, c: Context): bool = st.place.get(c) > 0
  pure def lineLength(st: State): int = CONTEXTS.filter(c => isInLine(st, c)).size()
  pure def firstInLine(st: State): Context = CONTEXTS.fold(NOBODY, (first, c) => if (st.place.get(c) == 1) c else first)

  // How many levels a context may have.
  pure def roomOf(c: Context): int = if (UNNAMED.contains(c)) 1 else MAX_LEVELS

  // The lock lets `c` in: it is free, or it names `c` as its holder already.
  pure def letsIn(st: State, c: Context): bool = st.holder == NOBODY or (st.holder == c and not(UNNAMED.contains(c)))

  // How many levels the call of `c` takes: all that it suspended, or one.
  pure def wanted(st: State, c: Context): int = if (st.suspended.get(c) > 0) st.suspended.get(c) else 1

  // `c` leaves the line, those behind it move up, and `c` lets go of its signal.
  // A raise that is still on its way to that signal wakes nobody.
  pure def steppedOut(st: State, c: Context): State = {
    ...st,
    place: CONTEXTS.mapBy(w =>
      if (w == c) 0
      else if (isInLine(st, c) and st.place.get(w) > st.place.get(c)) st.place.get(w) - 1
      else st.place.get(w)),
    raised: st.raised.exclude(Set(c)),
    raising: CONTEXTS.mapBy(l => if (st.raising.get(l) == c) LATE else st.raising.get(l)),
  }

  pure def entered(st: State, c: Context): State = {
    ...steppedOut(st, c),
    holder: c,
    depth: st.depth + wanted(st, c),
    levels: st.levels.set(c, st.levels.get(c) + wanted(st, c)),
    suspended: st.suspended.set(c, 0),
    doing: st.doing.set(c, "out"),
    answer: st.answer.set(c, "entered"),
  }

  pure def goneAway(st: State, c: Context): State = {
    ...steppedOut(st, c),
    doing: st.doing.set(c, "out"),
    answer: st.answer.set(c, "gave up"),
  }

  // The first try of a call that takes the lock.
  pure def tried(st: State, c: Context, within: bool): State =
    if (letsIn(st, c)) entered(st, c)
    else {
      ...st,
      doing: st.doing.set(c, "refused"),
      limited: if (within) st.limited.union(Set(c)) else st.limited.exclude(Set(c)),
    }

  // `Place::look`: in one closed section `c` takes the lock when it lets `c` in,
  // leaves the line when its time is over, and stands in line otherwise. So it
  // gives up only while another context holds the lock, and that one raises the
  // next when it leaves.
  pure def looked(st: State, c: Context, timeIsOver: bool): State =
    if (letsIn(st, c)) entered(st, c)
    else if (timeIsOver) goneAway(st, c)
    else {
      ...st,
      place: if (isInLine(st, c)) st.place else st.place.set(c, lineLength(st) + 1),
      doing: st.doing.set(c, "asleep"),
    }

  // `c` goes on to raise the first in line, if the lock is free and anyone waits.
  pure def passedOn(st: State, c: Context): State = {
    val first = if (st.holder == NOBODY) firstInLine(st) else NOBODY
    {
      ...st,
      raising: st.raising.set(c, first),
      doing: st.doing.set(c, if (first == NOBODY) "out" else "raising"),
    }
  }

  pure def givenBack(st: State, c: Context, levels: int): State = {
    ...st,
    holder: if (st.depth == levels) NOBODY else st.holder,
    depth: st.depth - levels,
    levels: st.levels.set(c, st.levels.get(c) - levels),
  }

  // The wait of `c` is over: it lowers its signal, and `c` looks at the lock.
  pure def woken(st: State, c: Context, timeIsOver: bool): State =
    looked({ ...st, raised: st.raised.exclude(Set(c)) }, c, timeIsOver)

  // What `c` shows the user of the cell when it tries to take the lock.
  pure def shownByATry(shown: contract::Contract, st: State, c: Context): contract::Contract =
    if (letsIn(st, c)) contract::enter(shown, c, wanted(st, c)) else shown

  pure def isBorrowed(st: State): bool = st.writer or st.readers > 0

  // A borrow keeps the level it came from, which may be the first one of `c`.
  pure def mayGiveUpALevel(st: State, c: Context): bool = st.levels.get(c) > (if (isBorrowed(st)) 1 else 0)

  pure def answered(st: State, c: Context, answer: str): State = { ...st, answer: st.answer.set(c, answer) }

  pure def readBy(st: State, c: Context): State =
    if (st.writer) answered(st, c, "borrow refused")
    else answered({ ...st, readers: st.readers + 1 }, c, "borrowed")

  pure def writtenBy(st: State, c: Context): State =
    if (st.writer or st.readers > 0) answered(st, c, "borrow refused")
    else answered({ ...st, writer: true }, c, "borrowed")

  // `c` frees the lock at every level. Beside a borrow the call unwinds instead, and
  // the unwind gives back the one level that it was called on.
  pure def suspendedBy(st: State, c: Context): State =
    if (isBorrowed(st)) answered(givenBack(st, c, 1), c, "suspend refused")
    else { ...givenBack(st, c, st.levels.get(c)), suspended: st.suspended.set(c, st.levels.get(c)) }

  def isOut(c: Context): bool = s.doing.get(c) == "out"
  def isAsleep(c: Context): bool = s.doing.get(c) == "asleep"
  def hasRoom(c: Context): bool = s.suspended.get(c) == 0 and s.levels.get(c) < roomOf(c)

  action enter(c: Context, within: bool): bool = all {
    isOut(c),
    hasRoom(c),
    s' = tried(s, c, within),
    seen' = shownByATry(seen, s, c),
  }

  action stand(c: Context, timeIsOver: bool): bool = all {
    s.doing.get(c) == "refused",
    timeIsOver implies s.limited.contains(c),
    s' = looked(s, c, timeIsOver),
    seen' = shownByATry(seen, s, c),
  }

  action wake(c: Context): bool = all {
    isAsleep(c),
    s.raised.contains(c),
    s' = woken(s, c, false),
    seen' = shownByATry(seen, s, c),
  }

  // The end of the limit may come together with a raise.
  action timeOut(c: Context): bool = all {
    isAsleep(c),
    s.limited.contains(c),
    s' = woken(s, c, true),
    seen' = shownByATry(seen, s, c),
  }

  action lookUnasked(c: Context): bool = all {
    isAsleep(c),
    not(s.raised.contains(c)),
    s' = woken(s, c, false),
    seen' = shownByATry(seen, s, c),
  }

  action breakOff(c: Context): bool = all {
    isAsleep(c),
    s.suspended.get(c) == 0,
    s' = passedOn({ ...steppedOut(s, c), answer: s.answer.set(c, "broke off") }, c),
    seen' = seen,
  }

  action leave(c: Context): bool = all {
    isOut(c),
    mayGiveUpALevel(s, c),
    s' = passedOn(givenBack(s, c, 1), c),
    seen' = contract::leave(seen, c, 1),
  }

  action unwind(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s' = passedOn({ ...givenBack(s, c, s.levels.get(c)), readers: 0, writer: false }, c),
    seen' = contract::leave(contract::returnAll(seen), c, s.levels.get(c)),
  }

  action suspend(c: Context): bool = all {
    isOut(c),
    mayGiveUpALevel(s, c),
    s' = passedOn(suspendedBy(s, c), c),
    seen' = contract::leave(seen, c, if (isBorrowed(s)) 1 else s.levels.get(c)),
  }

  action resume(c: Context): bool = all {
    isOut(c),
    s.suspended.get(c) > 0,
    s' = tried(s, c, false),
    seen' = shownByATry(seen, s, c),
  }

  action borrowShared(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s.readers < MAX_READERS,
    s' = readBy(s, c),
    seen' = if (s.writer) seen else contract::read(seen),
  }

  action borrowExclusive(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s' = writtenBy(s, c),
    seen' = if (isBorrowed(s)) seen else contract::write(seen),
  }

  action returnShared(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s.readers > 0,
    s' = { ...s, readers: s.readers - 1 },
    seen' = contract::returnRead(seen),
  }

  action returnExclusive(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s.writer,
    s' = { ...s, writer: false },
    seen' = contract::returnWrite(seen),
  }

  action raise(c: Context): bool = all {
    s.doing.get(c) == "raising",
    s' = {
      ...s,
      raised: if (s.raising.get(c) == LATE) s.raised else s.raised.union(Set(s.raising.get(c))),
      raising: s.raising.set(c, NOBODY),
      doing: s.doing.set(c, "out"),
    },
    seen' = seen,
  }

  // One choice of `step`, so that a random walk still does more with the lock than
  // with the value behind it.
  action stepWithABorrow(c: Context): bool = any {
    borrowShared(c),
    borrowExclusive(c),
    returnShared(c),
    returnExclusive(c),
  }

  action step = {
    nondet c = CONTEXTS.oneOf()
    nondet within = Set(true, false).oneOf()
    nondet timeIsOver = Set(true, false).oneOf()
    any {
      enter(c, within),
      stand(c, timeIsOver),
      wake(c),
      timeOut(c),
      lookUnasked(c),
      breakOff(c),
      leave(c),
      unwind(c),
      suspend(c),
      resume(c),
      raise(c),
      stepWithABorrow(c),
    }
  }

  // One context holds the lock at a time: whoever has a level is the holder, and
  // the depth counts its levels.
  pure def oneHolder(st: State): bool = and {
    (st.holder == NOBODY) iff (st.depth == 0),
    CONTEXTS.forall(c => st.levels.get(c) > 0 implies st.holder == c),
    st.holder != NOBODY implies st.levels.get(st.holder) == st.depth,
  }

  // Nobody sleeps beside a free lock: the first in line is raised, or a raise is
  // on its way to it.
  pure def nobodySleepsBesideAFreeLock(st: State): bool = {
    val first = firstInLine(st)
    (st.holder == NOBODY and lineLength(st) > 0) implies or {
      st.raised.contains(first),
      CONTEXTS.exists(c => st.raising.get(c) == first),
    }
  }

  // A context waits only for another one.
  pure def nobodyWaitsForItself(st: State): bool =
    CONTEXTS.forall(c => (st.doing.get(c) == "refused" or isInLine(st, c)) implies st.levels.get(c) == 0)

  // Those that sleep are in line, nobody else is, and no two share a place.
  pure def theLineIsWhoSleeps(st: State): bool = CONTEXTS.forall(c => and {
    isInLine(st, c) iff st.doing.get(c) == "asleep",
    st.place.get(c) <= lineLength(st),
    isInLine(st, c) implies CONTEXTS.forall(w => w != c implies st.place.get(w) != st.place.get(c)),
  })

  // A context whose last call ended without the lock does not hold it.
  pure def whoGaveUpHoldsNothing(st: State): bool =
    CONTEXTS.forall(c => WITHOUT_THE_LOCK.contains(st.answer.get(c)) implies st.holder != c)

  // Many read or one writes, and only while somebody holds the lock.
  pure def borrowsDoNotAlias(st: State): bool = and {
    st.writer implies st.readers == 0,
    isBorrowed(st) implies st.holder != NOBODY,
  }

  pure def keepsItsPromises(st: State): bool = and {
    oneHolder(st),
    nobodySleepsBesideAFreeLock(st),
    nobodyWaitsForItself(st),
    theLineIsWhoSleeps(st),
    whoGaveUpHoldsNothing(st),
    borrowsDoNotAlias(st),
  }

  // What the user of the cell has seen by the state `st`, if no promise is broken.
  pure def shownBy(st: State): contract::Contract =
    { inside: st.levels, readers: st.readers, writing: st.writer, isBroken: false }

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and { keepsItsPromises(s), contractKept }

  // (b) Reachability.
  val sawAThirdContextWait = lineLength(s) == 2
  val sawAHolderEnterAgainBesideAWaitingContext = s.depth == 2 and lineLength(s) > 0
  val sawALateRaise = CONTEXTS.exists(c => s.raising.get(c) == LATE)
  val sawARaisedContextBesideAHeldLock = s.holder != NOBODY and s.raised.size() > 0
  val sawAWaitThatGaveUpBesideOneThatGoesOn = CONTEXTS.exists(c => s.answer.get(c) == "gave up") and lineLength(s) > 0
  val sawALockTakenBackAtBothLevels = CONTEXTS.exists(c => s.suspended.get(c) == 2 and s.doing.get(c) == "asleep")
  val sawTwoReadersBesideAWaitingContext = s.readers == 2 and lineLength(s) > 0

  // `c` finds the lock held, and sleeps.
  action waits(c: Context, within: bool): bool = enter(c, within).then(stand(c, false))

  run theHolderEntersAgainTest = init
    .then(enter("A", false)).then(enter("A", true))
    .expect(s.holder == "A" and s.depth == 2)
    .then(leave("A"))
    .expect(s.holder == "A" and s.depth == 1)
    .then(leave("A"))
    .expect(s.holder == NOBODY and invariant)

  // B comes under the name of A, which the host gives every context, and waits all the same.
  run aNameWithoutAProofLetsNobodyInTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(enter("B", true))
    .expect(s.doing.get("B") == "refused" and s.holder == "A" and s.depth == 1 and s.readers == 1)
    .then(stand("B", true))
    .expect(s.answer.get("B") == "gave up" and s.levels.get("B") == 0 and invariant)

  run aWaitingContextGoesOnWhenTheHolderLeavesTest = init
    .then(enter("A", false)).then(waits("B", false))
    .expect(s.doing.get("B") == "asleep")
    .then(leave("A")).then(raise("A")).then(wake("B"))
    .expect(s.holder == "B" and s.answer.get("B") == "entered" and invariant)

  run aWaitingContextGoesOnWhenTheHolderUnwindsTest = init
    .then(enter("A", false)).then(enter("A", false)).then(waits("B", false))
    .then(unwind("A")).then(raise("A")).then(wake("B"))
    .expect(s.holder == "B" and s.levels.get("A") == 0 and invariant)

  // The holder leaves after it refused B and before B stands in line.
  run aLeaveBeforeTheWaitIsSeenTest = init
    .then(enter("A", false)).then(enter("B", false)).then(leave("A"))
    .expect(s.doing.get("A") == "out" and s.doing.get("B") == "refused")
    .then(stand("B", false))
    .expect(s.holder == "B" and invariant)

  // B is raised, but A comes back first, and B's time is over: C still goes on.
  run aWaitThatEndsWithItsRaiseHoldsNobodyUpTest = init
    .then(enter("A", false)).then(waits("B", true)).then(waits("C", false))
    .then(leave("A")).then(raise("A")).then(enter("A", false))
    .expect(s.raised.contains("B") and s.holder == "A")
    .then(timeOut("B"))
    .expect(s.answer.get("B") == "gave up" and firstInLine(s) == "C")
    .then(leave("A")).then(raise("A")).then(wake("C"))
    .expect(s.holder == "C" and invariant)

  // A context whose time is over still takes a lock that is free by then.
  run aFreeLockIsTakenAtTheEndOfTheLimitTest = init
    .then(enter("A", false)).then(waits("B", true)).then(leave("A")).then(timeOut("B"))
    .expect(s.holder == "B" and s.raising.get("A") == LATE)
    .then(raise("A"))
    .expect(s.raised == Set() and invariant)

  run aLockThatIsSuspendedIsTakenBackAtEveryLevelTest = init
    .then(enter("A", false)).then(enter("A", false)).then(waits("B", false)).then(suspend("A"))
    .expect(s.holder == NOBODY and s.raising.get("A") == "B")
    .then(raise("A")).then(wake("B")).then(resume("A")).then(stand("A", false))
    .expect(s.doing.get("A") == "asleep")
    .then(leave("B")).then(raise("B")).then(wake("A"))
    .expect(s.holder == "A" and s.depth == 2 and invariant)

  run aWaitThatUnwindsPassesItsRaiseOnTest = init
    .then(enter("A", false)).then(waits("B", false)).then(waits("C", false))
    .then(leave("A")).then(raise("A")).then(breakOff("B"))
    .expect(s.raising.get("B") == "C" and invariant)
    .then(raise("B")).then(wake("C"))
    .expect(s.holder == "C" and invariant)

  run sharedBorrowsLiveTogetherTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(enter("A", false)).then(borrowShared("A"))
    .expect(s.readers == 2 and s.answer.get("A") == "borrowed" and invariant)
    .then(borrowExclusive("A"))
    .expect(s.answer.get("A") == "borrow refused" and s.readers == 2 and not(s.writer) and invariant)
    .then(returnShared("A")).then(returnShared("A")).then(borrowExclusive("A"))
    .expect(s.writer and s.readers == 0 and invariant)

  run anExclusiveBorrowKeepsTheOthersOutTest = init
    .then(enter("B", false)).then(borrowExclusive("B")).then(borrowShared("B"))
    .expect(s.answer.get("B") == "borrow refused" and s.writer and s.readers == 0 and invariant)
    .then(returnExclusive("B")).then(borrowShared("B"))
    .expect(s.readers == 1 and not(s.writer) and invariant)

  // The refused call gives back its own level, and the borrow of the outer one goes on.
  run aSuspensionBesideABorrowIsRefusedTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(enter("A", false)).then(suspend("A"))
    .expect(s.answer.get("A") == "suspend refused" and s.holder == "A" and s.depth == 1 and s.readers == 1)
    .then(returnShared("A")).then(suspend("A"))
    .expect(s.holder == NOBODY and s.suspended.get("A") == 1 and invariant)

  run anUnwindGivesTheBorrowsBackTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(borrowShared("A")).then(waits("B", false))
    .then(unwind("A")).then(raise("A")).then(wake("B")).then(borrowExclusive("B"))
    .expect(s.holder == "B" and s.writer and s.answer.get("B") == "borrowed" and invariant)

  // (a) The mistakes.

  // The lock is free, and nobody raises the first in line.
  action bugLeaveWithoutARaise(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s' = givenBack(s, c, 1),
    seen' = seen,
  }

  run bugLeaveWithoutARaiseIsFoundTest = init
    .then(enter("A", false)).then(waits("B", false)).then(bugLeaveWithoutARaise("A"))
    .expect(not(nobodySleepsBesideAFreeLock(s)))

  // A context whose time is over goes away without a look at the lock, and takes
  // the raise with it.
  action bugGiveUpWithoutALook(c: Context): bool = all {
    isAsleep(c),
    s.limited.contains(c),
    s' = goneAway(s, c),
    seen' = seen,
  }

  run bugGiveUpWithoutALookIsFoundTest = init
    .then(enter("A", false)).then(waits("B", true)).then(waits("C", false))
    .then(leave("A")).then(raise("A")).then(bugGiveUpWithoutALook("B"))
    .expect(not(nobodySleepsBesideAFreeLock(s)))

  // A context whose time is over goes away, and stays in line for the next raise.
  action bugGiveUpInLine(c: Context): bool = all {
    isAsleep(c),
    s.limited.contains(c),
    not(letsIn(s, c)),
    s' = { ...goneAway(s, c), place: s.place },
    seen' = seen,
  }

  run bugGiveUpInLineIsFoundTest = init
    .then(enter("A", false)).then(waits("B", true)).then(bugGiveUpInLine("B"))
    .expect(not(theLineIsWhoSleeps(s)))

  // A context whose time is over takes the lock that is free by then, and tells
  // that it gave up.
  action bugGiveUpWithTheLock(c: Context): bool = all {
    isAsleep(c),
    s.limited.contains(c),
    letsIn(s, c),
    s' = { ...entered(s, c), answer: s.answer.set(c, "gave up") },
    seen' = seen,
  }

  run bugGiveUpWithTheLockIsFoundTest = init
    .then(enter("A", false)).then(waits("B", true)).then(leave("A")).then(bugGiveUpWithTheLock("B"))
    .expect(not(whoGaveUpHoldsNothing(s)))

  // The holder is taken for another context when it comes again.
  action bugEnterAgainAsAnother(c: Context): bool = all {
    isOut(c),
    s.holder == c,
    s' = { ...s, doing: s.doing.set(c, "refused") },
    seen' = seen,
  }

  run bugEnterAgainAsAnotherIsFoundTest = init
    .then(enter("A", false)).then(bugEnterAgainAsAnother("A"))
    .expect(not(nobodyWaitsForItself(s)))

  // The lock takes the host's word for who comes, and the host gives `c` the name of the
  // holder: `c` gets in beside it.
  action bugTrustTheName(c: Context): bool = all {
    isOut(c),
    s.holder != NOBODY,
    s.holder != c,
    s' = entered(s, c),
    seen' = contract::enter(seen, c, 1),
  }

  run bugTrustTheNameIsFoundTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(bugTrustTheName("B"))
    .expect(not(oneHolder(s)) and not(contractKept))

  // The first look and the place in line are two closed sections, and the holder
  // leaves between them.
  action bugStandWithoutALook(c: Context): bool = all {
    s.doing.get(c) == "refused",
    s' = { ...s, place: s.place.set(c, lineLength(s) + 1), doing: s.doing.set(c, "asleep") },
    seen' = seen,
  }

  run bugStandWithoutALookIsFoundTest = init
    .then(enter("A", false)).then(enter("B", false)).then(leave("A")).then(bugStandWithoutALook("B"))
    .expect(not(nobodySleepsBesideAFreeLock(s)))

  // The lock is free as soon as the holder gives one level back.
  action bugLeaveFreesEveryLevel(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s' = passedOn({ ...givenBack(s, c, 1), holder: NOBODY, depth: 0 }, c),
    seen' = seen,
  }

  run bugLeaveFreesEveryLevelIsFoundTest = init
    .then(enter("A", false)).then(enter("A", false)).then(bugLeaveFreesEveryLevel("A"))
    .expect(not(oneHolder(s)))

  // Two contexts without a name are taken for one.
  action bugTakeOneUnnamedForAnother(c: Context): bool = all {
    isOut(c),
    hasRoom(c),
    UNNAMED.contains(c) and UNNAMED.contains(s.holder),
    s' = entered(s, c),
    seen' = seen,
  }

  run bugTakeOneUnnamedForAnotherIsFoundTest = init
    .then(enter("B", false)).then(bugTakeOneUnnamedForAnother("C"))
    .expect(not(oneHolder(s)))

  // A wait that unwinds keeps the raise that it got.
  action bugBreakOffWithoutARaise(c: Context): bool = all {
    isAsleep(c),
    s.suspended.get(c) == 0,
    s' = { ...steppedOut(s, c), doing: s.doing.set(c, "out"), answer: s.answer.set(c, "broke off") },
    seen' = seen,
  }

  run bugBreakOffWithoutARaiseIsFoundTest = init
    .then(enter("A", false)).then(waits("B", false)).then(waits("C", false))
    .then(leave("A")).then(raise("A")).then(bugBreakOffWithoutARaise("B"))
    .expect(not(nobodySleepsBesideAFreeLock(s)))

  // A reader gets in beside the writer.
  action bugReadBesideAWriter(c: Context): bool = all {
    s.levels.get(c) > 0,
    s.writer,
    s' = { ...s, readers: s.readers + 1 },
    seen' = contract::read(seen),
  }

  run bugReadBesideAWriterIsFoundTest = init
    .then(enter("A", false)).then(borrowExclusive("A")).then(bugReadBesideAWriter("A"))
    .expect(not(borrowsDoNotAlias(s)) and not(contractKept))

  // The lock is free while a borrow lives.
  action bugSuspendBesideABorrow(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    isBorrowed(s),
    s' = passedOn({ ...givenBack(s, c, s.levels.get(c)), suspended: s.suspended.set(c, s.levels.get(c)) }, c),
    seen' = contract::leave(seen, c, s.levels.get(c)),
  }

  run bugSuspendBesideABorrowIsFoundTest = init
    .then(enter("A", false)).then(borrowShared("A")).then(enter("A", false)).then(bugSuspendBesideABorrow("A"))
    .expect(not(borrowsDoNotAlias(s)) and not(contractKept))

  // A holder that unwinds leaves its borrow behind.
  action bugUnwindKeepsTheBorrows(c: Context): bool = all {
    isOut(c),
    s.levels.get(c) > 0,
    s' = passedOn(givenBack(s, c, s.levels.get(c)), c),
    seen' = contract::leave(seen, c, s.levels.get(c)),
  }

  run bugUnwindKeepsTheBorrowsIsFoundTest = init
    .then(enter("A", false)).then(borrowExclusive("A")).then(bugUnwindKeepsTheBorrows("A"))
    .expect(not(borrowsDoNotAlias(s)) and not(contractKept))

  // The proof by induction. What the records of a state look like, besides the
  // promises: the raises that are on their way go to the line, and every record
  // stays within the bounds of `anyGoodState`, so a step leads to a state that
  // the proof starts from as well.
  pure def keepsItsRecords(st: State): bool = CONTEXTS.forall(c => and {
    CONTEXTS.union(Set(NOBODY)).contains(st.holder),
    st.limited.union(st.raised).subseteq(CONTEXTS),
    st.place.get(c) >= 0,
    st.levels.get(c).in(0.to(roomOf(c))),
    st.suspended.get(c).in(0.to(roomOf(c))),
    st.suspended.get(c) > 0 implies st.levels.get(c) == 0,
    DOINGS.contains(st.doing.get(c)),
    ANSWERS.contains(st.answer.get(c)),
    st.readers.in(0.to(MAX_READERS)),
    st.raised.contains(c) implies isInLine(st, c),
    (st.raising.get(c) == NOBODY) iff (st.doing.get(c) != "raising"),
    or {
      Set(NOBODY, LATE).contains(st.raising.get(c)),
      CONTEXTS.exists(w => st.raising.get(c) == w and isInLine(st, w)),
    },
  })

  pure def isGood(st: State): bool = keepsItsPromises(st) and keepsItsRecords(st)

  action anyGoodState = {
    nondet holder = CONTEXTS.union(Set(NOBODY)).oneOf()
    nondet depth = 0.to(MAX_LEVELS).oneOf()
    nondet place = CONTEXTS.setOfMaps(0.to(CONTEXTS.size())).oneOf()
    nondet levels = CONTEXTS.setOfMaps(0.to(MAX_LEVELS)).oneOf()
    nondet suspended = CONTEXTS.setOfMaps(0.to(MAX_LEVELS)).oneOf()
    nondet doing = CONTEXTS.setOfMaps(DOINGS).oneOf()
    nondet limited = CONTEXTS.powerset().oneOf()
    nondet raised = CONTEXTS.powerset().oneOf()
    nondet raising = CONTEXTS.setOfMaps(CONTEXTS.union(Set(NOBODY, LATE))).oneOf()
    nondet answer = CONTEXTS.setOfMaps(ANSWERS).oneOf()
    nondet readers = 0.to(MAX_READERS).oneOf()
    nondet writer = Set(true, false).oneOf()
    val st = {
      holder: holder,
      depth: depth,
      place: place,
      levels: levels,
      suspended: suspended,
      doing: doing,
      limited: limited,
      raised: raised,
      raising: raising,
      answer: answer,
      readers: readers,
      writer: writer,
    }
    all {
      isGood(st),
      s' = st,
      seen' = shownBy(st),
    }
  }

  run theFirstStateIsGoodTest = init.expect(isGood(s))
}

module reentrant_lock_induction {
  import reentrant_lock as lock

  action init = lock::anyGoodState
  action step = lock::step
  val invariant = and {
    lock::isGood(lock::s),
    lock::seen == lock::shownBy(lock::s),
    lock::contractKept,
  }
}
