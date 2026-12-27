// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Per-parent `ChildrenHub` state machine modeling child name reservations, noted/visible
// child installation, dying sets, wait reasons (`Creation`, `Recreation`, `Termination`),
// `clear_on_terminate`, and per-parent function references (#2440).
//
// Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:23-224`
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:132-245`
//
// Deliberate differences:
// - `ChildrenHub` guards its `ChildrenState` with a per-parent `LockCell` instead of
//   immutable container CAS, preserving identical container state transitions and keeping
//   distinct parents' locks disjoint.
// - Function references live alongside `by_name` inside `ChildrenState` so one parent's
//   teardown clears both in a single leaf lock section while keeping cell and function
//   namespaces independent (`getSingleChild` still prefers visible cell children first).
module children_container {
  import children_container_rules as contract from "../boundary/children_container_boundary"

  pure val NAMES: Set[str] = Set("a", "b")

  type Slot = Empty | Reserved | Noted | Visible
  type WaitKind = NoWait | WaitCreation | WaitRecreation | WaitTermination
  type Pick = PickNone | PickCell | PickFnRef
  type Outcome = Ok | NameTaken | RefusedTerminating | WaitCompleted | NoOp

  type State = {
    slots: str -> Slot,
    dying: Set[str],
    wait: WaitKind,
    terminated: bool,
    fnRefs: Set[str],
    fnClosed: bool,
    lastOutcome: Outcome,
  }

  var now: State
  var seen: contract::Contract

  // What the contract has seen before the first action.
  pure val nothingSeen: contract::Contract = contract::fresh

  pure def isInstalled(slot: Slot): bool = slot == Noted or slot == Visible

  pure def installedNames(s: State): Set[str] =
    NAMES.filter(n => isInstalled(s.slots.get(n)))

  pure def visibleNames(s: State): Set[str] =
    NAMES.filter(n => s.slots.get(n) == Visible)

  pure def pickSingle(s: State, n: str): Pick =
    if (s.terminated) PickNone
    else if (s.slots.get(n) == Visible) PickCell
    else if (n.in(s.fnRefs)) PickFnRef
    else PickNone

  pure def isTerminatingState(s: State): bool =
    s.terminated or s.wait == WaitTermination

  pure def waitsForChildrenState(s: State): bool =
    s.wait == WaitCreation or s.wait == WaitRecreation

  pure def track(
    c: contract::Contract,
    s: State,
    dupReserve: bool,
    termReserve: bool,
    waitDone: bool,
  ): contract::Contract =
    contract::observe(
      c,
      dupReserve,
      termReserve,
      NAMES.exists(n => s.slots.get(n) != Visible and n.in(visibleNames(s))),
      waitDone and s.dying != Set(),
      s.terminated and (installedNames(s) != Set() or s.dying != Set()),
      NAMES.exists(n => not(s.terminated) and s.slots.get(n) == Visible and pickSingle(s, n) != PickCell),
    )

  action init = all {
    now' = {
      slots: NAMES.mapBy(_ => Empty),
      dying: Set(),
      wait: NoWait,
      terminated: false,
      fnRefs: Set(),
      fnClosed: false,
      lastOutcome: Ok,
    },
    seen' = contract::fresh,
  }

  action reserve(name: str): bool = {
    val slot = now.slots.get(name)
    val terminating = isTerminatingState(now)
    val after =
      if (terminating) { ...now, lastOutcome: RefusedTerminating }
      else if (slot != Empty) { ...now, lastOutcome: NameTaken }
      else { ...now, slots: now.slots.set(name, Reserved), lastOutcome: Ok }
    val dup = after.lastOutcome == Ok and slot != Empty
    val term = after.lastOutcome == Ok and terminating
    all { now' = after, seen' = track(seen, after, dup, term, false) }
  }

  action unreserve(name: str): bool = {
    val after =
      if (now.slots.get(name) == Reserved)
        { ...now, slots: now.slots.set(name, Empty), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action commitNoted(name: str): bool = {
    val after =
      if (not(now.terminated) and now.slots.get(name) == Reserved)
        { ...now, slots: now.slots.set(name, Noted), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action commitReady(name: str): bool = {
    val after =
      if (not(now.terminated) and now.slots.get(name) == Reserved)
        { ...now, slots: now.slots.set(name, Visible), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action initChild(name: str): bool = {
    val after =
      if (now.slots.get(name) == Noted)
        { ...now, slots: now.slots.set(name, Visible), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action markDying(name: str): bool = {
    val after =
      if (isInstalled(now.slots.get(name)))
        { ...now, dying: now.dying.union(Set(name)), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action beginStopAll(reason: WaitKind): bool = {
    val targets = installedNames(now)
    val nextDying = now.dying.union(targets)
    val nextWait =
      if (now.terminated) NoWait
      else if (reason == WaitTermination or nextDying != Set()) reason
      else now.wait
    val after =
      if (now.terminated) { ...now, lastOutcome: NoOp }
      else { ...now, dying: nextDying, wait: nextWait, lastOutcome: Ok }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action removeChild(name: str): bool = {
    val wasInstalled = isInstalled(now.slots.get(name))
    val nextDying = now.dying.exclude(Set(name))
    val completed = wasInstalled and nextDying == Set() and now.wait != NoWait
    val becameTerminated = completed and now.wait == WaitTermination
    val nextWait =
      if (completed) NoWait
      else now.wait
    val nextSlots =
      if (becameTerminated) NAMES.mapBy(_ => Empty)
      else now.slots.set(name, Empty)
    val after =
      if (not(wasInstalled)) { ...now, lastOutcome: NoOp }
      else {
        ...now,
        slots: nextSlots,
        dying: nextDying,
        wait: nextWait,
        terminated: now.terminated or becameTerminated,
        lastOutcome: if (completed) WaitCompleted else Ok,
      }
    all { now' = after, seen' = track(seen, after, false, false, completed) }
  }

  action addFunctionRef(name: str): bool = {
    val after =
      if (now.fnClosed or name.in(now.fnRefs)) { ...now, lastOutcome: NoOp }
      else { ...now, fnRefs: now.fnRefs.union(Set(name)), lastOutcome: Ok }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action removeFunctionRef(name: str): bool = {
    val after =
      if (name.in(now.fnRefs)) { ...now, fnRefs: now.fnRefs.exclude(Set(name)), lastOutcome: Ok }
      else { ...now, lastOutcome: NoOp }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action clearOnTerminate = {
    val after = {
      slots: NAMES.mapBy(_ => Empty),
      dying: Set(),
      wait: NoWait,
      terminated: true,
      fnRefs: Set(),
      fnClosed: true,
      lastOutcome: Ok,
    }
    all { now' = after, seen' = track(seen, after, false, false, false) }
  }

  action reserveAny = {
    nondet name = NAMES.oneOf()
    reserve(name)
  }

  action unreserveAny = {
    nondet name = NAMES.oneOf()
    unreserve(name)
  }

  action commitNotedAny = {
    nondet name = NAMES.oneOf()
    commitNoted(name)
  }

  action commitReadyAny = {
    nondet name = NAMES.oneOf()
    commitReady(name)
  }

  action initChildAny = {
    nondet name = NAMES.oneOf()
    initChild(name)
  }

  action markDyingAny = {
    nondet name = NAMES.oneOf()
    markDying(name)
  }

  action beginStopForCreation = beginStopAll(WaitCreation)

  action beginStopForTermination = beginStopAll(WaitTermination)

  action removeChildAny = {
    nondet name = NAMES.oneOf()
    removeChild(name)
  }

  action addFunctionRefAny = {
    nondet name = NAMES.oneOf()
    addFunctionRef(name)
  }

  action removeFunctionRefAny = {
    nondet name = NAMES.oneOf()
    removeFunctionRef(name)
  }

  action step = any {
    reserveAny,
    unreserveAny,
    commitNotedAny,
    commitReadyAny,
    initChildAny,
    markDyingAny,
    beginStopForCreation,
    beginStopForTermination,
    removeChildAny,
    addFunctionRefAny,
    removeFunctionRefAny,
    clearOnTerminate,
  }

  val dyingSubsetOfInstalled = now.dying.subseteq(installedNames(now))

  val terminatedIsEmpty =
    now.terminated implies (
      NAMES.forall(n => now.slots.get(n) == Empty)
      and now.dying == Set()
      and now.wait == NoWait
    )

  val closedFnRefsEmpty =
    now.fnClosed implies (now.fnRefs == Set())

  val reservedHiddenFromVisible =
    NAMES.forall(n => now.slots.get(n) == Reserved implies not(n.in(visibleNames(now))))

  val singleChildPrefersVisibleCell =
    NAMES.forall(n =>
      (not(now.terminated) and now.slots.get(n) == Visible) implies pickSingle(now, n) == PickCell
    )

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    dyingSubsetOfInstalled,
    terminatedIsEmpty,
    closedFnRefsEmpty,
    reservedHiddenFromVisible,
    singleChildPrefersVisibleCell,
  }

  run reserveNotedInitAndRemoveTest = init
    .then(addFunctionRef("a"))
    .then(reserve("a"))
    .expect(now.lastOutcome == Ok and pickSingle(now, "a") == PickFnRef and invariant)
    .then(commitNoted("a"))
    .expect(pickSingle(now, "a") == PickFnRef and not("a".in(visibleNames(now))) and invariant)
    .then(initChild("a"))
    .expect(pickSingle(now, "a") == PickCell and "a".in(visibleNames(now)) and invariant)
    .then(removeChild("a"))
    .expect(pickSingle(now, "a") == PickFnRef and invariant)

  run terminationRefusesReserveAndCompletesOnLastChildTest = init
    .then(reserve("a"))
    .then(commitReady("a"))
    .then(reserve("b"))
    .then(commitReady("b"))
    .then(beginStopAll(WaitTermination))
    .expect(isTerminatingState(now) and not(waitsForChildrenState(now)) and invariant)
    .then(beginStopAll(WaitCreation))
    .expect(waitsForChildrenState(now) and not(isTerminatingState(now)) and invariant)
    .then(beginStopAll(WaitTermination))
    .expect(isTerminatingState(now) and not(waitsForChildrenState(now)) and invariant)
    .then(reserve("a"))
    .expect(now.lastOutcome == RefusedTerminating and invariant)
    .then(removeChild("a"))
    .expect(now.lastOutcome == Ok and isTerminatingState(now) and not(now.terminated) and invariant)
    .then(removeChild("b"))
    .expect(now.lastOutcome == WaitCompleted and now.terminated and now.wait == NoWait and isTerminatingState(now) and invariant)
    .then(beginStopAll(WaitCreation))
    .expect(now.terminated and now.wait == NoWait and isTerminatingState(now) and invariant)
    .then(clearOnTerminate)
    .expect(now.terminated and now.fnClosed and invariant)
}

// `invariant` is proved by induction (#3176): it holds in `init`, and one step from any state that
// keeps it, reachable or not, keeps it. One step is enough for walks of every length.
module children_container_induction {
  import children_container as container

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  // Every value of `now`. `contractKept` allows no other `seen` than a fresh one: each of its fields
  // is a violation latch.
  action anywhere: bool = {
    val kinds = Set(container::Empty, container::Reserved, container::Noted, container::Visible)
    nondet slots = container::NAMES.setOfMaps(kinds).oneOf()
    nondet dying = container::NAMES.powerset().oneOf()
    nondet wait = Set(
      container::NoWait, container::WaitCreation, container::WaitRecreation, container::WaitTermination
    ).oneOf()
    nondet terminated = Set(false, true).oneOf()
    nondet fnRefs = container::NAMES.powerset().oneOf()
    nondet fnClosed = Set(false, true).oneOf()
    nondet lastOutcome = Set(
      container::Ok, container::NameTaken, container::RefusedTerminating, container::WaitCompleted, container::NoOp
    ).oneOf()
    all {
      container::now' = {
        slots: slots,
        dying: dying,
        wait: wait,
        terminated: terminated,
        fnRefs: fnRefs,
        fnClosed: fnClosed,
        lastOutcome: lastOutcome,
      },
      container::seen' = container::nothingSeen,
    }
  }

  action init = any {
    all { isAnywhere' = false, container::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, container::invariant, isAnywhere' = false, container::step }

  // The contract, which every start keeps as well, and `isAnywhere or container::invariant`. The
  // checker takes the parts of a `forall` one by one, which is quicker.
  val invariant = and {
    container::contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => container::invariant),
  }
}
