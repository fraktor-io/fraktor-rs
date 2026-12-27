// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a stream `LockCell` takes its `RawLock` and lets it go (`LockCell::with`).
//
// | spec | Rust |
// |---|---|
// | `enters` | `with` on a free lock: `try_acquire`, or `try_lock` after `AcquireRefusal::SectionsOnly` |
// | `waits` | `with` on a held lock: `lock`, after `AcquireRefusal::Held` or after `try_lock` returned `false` |
// | `returns` | the section returns, and `Acquired::drop` or the closed section lets the lock go |
// | `unwinds` | the section panics, and the lock goes the same way while the panic unwinds |
//
// The end of a section and the entry of the caller that waits for it are one step, because the waiting caller goes on
// by itself.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the release runs in a `Drop`, so `unwinds`
// needs a step of its own. The cell keeps no callback after `with` has ended. A section that calls `with` on its own
// cell breaks the rules of `LockCell`, and the model leaves it out.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-323, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:211-214
// spec: no counterpart.
// Differences: Pekko calls `ReentrantLock.lock` at once. The cell asks without waiting first, see the boundary.
module stream_lock_cell_impl {
  import stream_lock_cell_rules as contract from "../boundary/stream_lock_cell_boundary"

  // fraktor-added: `TwoCalls` offers `try_acquire` and `release`, `SectionsOnly` keeps the defaults of `RawLock`.
  type Offer = TwoCalls | SectionsOnly

  // Where the last call of `with` is, or how it ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-323
  type Stage = Idle | Waiting | Inside | Returned | Unwound

  // fraktor-added: the calls of the lock that the last call of `with` has made on its way in.
  type Way = Unasked | ByTryAcquire | ByTryLock | ByLockAfterTryAcquire | ByLockAfterTryLock

  // fraktor-added: one record for the lock, its callers and the contract state.
  type State = { offer: Offer, isHeld: bool, stage: str -> Stage, way: str -> Way, seen: contract::Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ offer: Offer })
    | Enters({ context: str })
    | Waits({ context: str })
    | Returns({ context: str })
    | Unwinds({ context: str })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether the last call of `with` is over.
  pure def isOver(stage: Stage): bool = Set(Idle, Returned, Unwound).contains(stage)

  // fraktor-added: the way into a free lock. `SectionsOnly` does not say whether the lock is free, `try_lock` does.
  pure def wayIntoFree(offer: Offer): Way = if (offer == TwoCalls) ByTryAcquire else ByTryLock

  // fraktor-added: the way into a held lock. After `Held` the cell does not ask again.
  pure def wayIntoHeld(offer: Offer): Way = if (offer == TwoCalls) ByLockAfterTryAcquire else ByLockAfterTryLock

  // The context is inside.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-322
  pure def entered(s: State, context: str): State =
    { ...s, isHeld: true, stage: s.stage.set(context, Inside), seen: contract::enters(s.seen, context) }

  // The section has ended as `ending`, and the caller that waits is the next one inside.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:322-323
  pure def ended(s: State, context: str, ending: Stage): State = {
    val free = {
      ...s,
      isHeld: false,
      stage: s.stage.set(context, ending),
      seen: contract::leaves(s.seen, context, true),
    }
    contract::CONTEXTS.filter(other => free.stage.get(other) == Waiting)
      .fold(free, (after, other) => entered(after, other))
  }

  // fraktor-added: the section has ended as `ending`, and the lock is still held.
  pure def endedWithTheLock(s: State, context: str, ending: Stage): State =
    { ...s, stage: s.stage.set(context, ending), seen: contract::leaves(s.seen, context, false) }

  // fraktor-added: the start of a named run.
  action initWith(offer: Offer): bool = all {
    state' = {
      offer: offer,
      isHeld: false,
      stage: contract::CONTEXTS.mapBy(_ => Idle),
      way: contract::CONTEXTS.mapBy(_ => Unasked),
      seen: contract::initial,
    },
    lastAction' = Init({ offer: offer }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:211-214
  action init: bool = {
    nondet offer = Set(TwoCalls, SectionsOnly).oneOf()
    initWith(offer)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-322
  action enters(context: str): bool = all {
    isOver(state.stage.get(context)),
    not(state.isHeld),
    state' = entered({ ...state, way: state.way.set(context, wayIntoFree(state.offer)) }, context),
    lastAction' = Enters({ context: context }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:320
  action waits(context: str): bool = all {
    isOver(state.stage.get(context)),
    state.isHeld,
    state' = {
      ...state,
      stage: state.stage.set(context, Waiting),
      way: state.way.set(context, wayIntoHeld(state.offer)),
      seen: contract::waits(state.seen, state.isHeld),
    },
    lastAction' = Waits({ context: context }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:321-323
  action returns(context: str): bool = all {
    state.stage.get(context) == Inside,
    state' = ended(state, context, Returned),
    lastAction' = Returns({ context: context }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:321-323
  action unwinds(context: str): bool = all {
    state.stage.get(context) == Inside,
    state' = ended(state, context, Unwound),
    lastAction' = Unwinds({ context: context }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet context = contract::CONTEXTS.oneOf()
    any { enters(context), waits(context), returns(context), unwinds(context) }
  }

  // fraktor-added: negative control, `release` is skipped when the section returns.
  action mutantReturnKeepsTheLock(context: str): bool = all {
    state.stage.get(context) == Inside,
    state' = endedWithTheLock(state, context, Returned),
    lastAction' = Returns({ context: context }),
  }

  // fraktor-added: negative control, `release` is skipped when the section unwinds. A caller that waits stays there.
  action mutantUnwindKeepsTheLock(context: str): bool = all {
    state.stage.get(context) == Inside,
    state' = endedWithTheLock(state, context, Unwound),
    lastAction' = Unwinds({ context: context }),
  }

  // fraktor-added: negative control, `try_lock` is skipped after `SectionsOnly`, so a free lock is waited for.
  action mutantFreeLockIsWaitedFor(context: str): bool = all {
    state.offer == SectionsOnly,
    isOver(state.stage.get(context)),
    not(state.isHeld),
    state' = entered(
      {
        ...state,
        way: state.way.set(context, ByLockAfterTryAcquire),
        seen: contract::waits(state.seen, state.isHeld),
      },
      context
    ),
    lastAction' = Enters({ context: context }),
  }

  // fraktor-added: negative control, a free lock that offers the two calls is entered through a closed section.
  action mutantTwoCallsAreNotUsed(context: str): bool = all {
    state.offer == TwoCalls,
    isOver(state.stage.get(context)),
    not(state.isHeld),
    state' = entered({ ...state, way: state.way.set(context, ByTryLock) }, context),
    lastAction' = Enters({ context: context }),
  }

  // fraktor-added: negative control, the refusal `Held` is passed over, and the section runs beside the other one.
  action mutantHeldLockIsEntered(context: str): bool = all {
    isOver(state.stage.get(context)),
    state.isHeld,
    state' = entered({ ...state, way: state.way.set(context, ByTryAcquire) }, context),
    lastAction' = Waits({ context: context }),
  }

  // fraktor-added: negative control, `try_lock` is skipped after `SectionsOnly`, and the lock happens to be held.
  action mutantHeldLockIsNotAsked(context: str): bool = all {
    state.offer == SectionsOnly,
    isOver(state.stage.get(context)),
    state.isHeld,
    state' = {
      ...state,
      stage: state.stage.set(context, Waiting),
      way: state.way.set(context, ByLockAfterTryAcquire),
      seen: contract::waits(state.seen, state.isHeld),
    },
    lastAction' = Waits({ context: context }),
  }

  // The lock is held exactly while a section runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-323
  val lockIsHeldForASection: bool =
    state.isHeld iff contract::CONTEXTS.exists(context => state.stage.get(context) == Inside)

  // fraktor-added: a caller waits only behind a section, so it cannot be left behind.
  val nobodyWaitsForAFreeLock: bool =
    contract::CONTEXTS.forall(context => state.stage.get(context) == Waiting implies state.isHeld)

  // fraktor-added: the way in is one that the refusals of the lock lead to.
  val waysMatchTheLock: bool = contract::CONTEXTS.forall(context =>
    Set(Unasked, wayIntoFree(state.offer), wayIntoHeld(state.offer)).contains(state.way.get(context)))

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    lockIsHeldForASection,
    nobodyWaitsForAFreeLock,
    waysMatchTheLock,
  }

  // fraktor-added: `try_acquire` and `release`, twice, so that the second call shows that the first let the lock go.
  run aFreeLockIsTakenAndReleasedTest = initWith(TwoCalls)
    .then(enters("A")).expect(state.way.get("A") == ByTryAcquire and invariant)
    .then(returns("A")).expect(not(state.isHeld) and invariant)
    .then(enters("B")).expect(state.stage.get("B") == Inside and invariant)
    .then(returns("B")).expect(not(state.isHeld) and invariant)

  // fraktor-added: `Held` leads to `lock`, and the caller enters when the other section returns.
  run aHeldLockIsWaitedForTest = initWith(TwoCalls)
    .then(enters("A"))
    .then(waits("B"))
    .expect(state.way.get("B") == ByLockAfterTryAcquire and state.stage.get("B") == Waiting and invariant)
    .then(returns("A")).expect(state.stage.get("B") == Inside and state.isHeld and invariant)
    .then(waits("A")).expect(state.stage.get("A") == Waiting and invariant)
    .then(returns("B")).expect(state.stage.get("A") == Inside and invariant)
    .then(returns("A")).expect(not(state.isHeld) and invariant)

  // fraktor-added: `SectionsOnly` leads to `try_lock`, which is enough for a free lock.
  run aFreeLockWithSectionsOnlyIsNotWaitedForTest = initWith(SectionsOnly)
    .then(enters("A")).expect(state.way.get("A") == ByTryLock and invariant)
    .then(returns("A")).expect(not(state.isHeld) and invariant)
    .then(enters("B")).expect(state.stage.get("B") == Inside and invariant)
    .then(returns("B")).expect(not(state.isHeld) and invariant)

  // fraktor-added: `SectionsOnly` leads to `try_lock` and then to `lock`.
  run aHeldLockWithSectionsOnlyIsWaitedForTest = initWith(SectionsOnly)
    .then(enters("A"))
    .then(waits("B"))
    .expect(state.way.get("B") == ByLockAfterTryLock and state.stage.get("B") == Waiting and invariant)
    .then(returns("A")).expect(state.stage.get("B") == Inside and state.isHeld and invariant)
    .then(returns("B")).expect(not(state.isHeld) and invariant)

  // The next call enters after an unwind, by the same caller and by the other one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:321-323
  run anUnwindReleasesTheLockTest = initWith(TwoCalls)
    .then(enters("A"))
    .then(unwinds("A")).expect(state.stage.get("A") == Unwound and not(state.isHeld) and invariant)
    .then(enters("A")).expect(state.way.get("A") == ByTryAcquire and invariant)
    .then(unwinds("A"))
    .then(enters("B")).expect(state.stage.get("B") == Inside and invariant)
    .then(returns("B")).expect(not(state.isHeld) and invariant)

  // The caller that waits enters after an unwind, and unwinds from the closed section of `lock` itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:321-323
  run anUnwindLetsTheWaitingCallerInTest = initWith(TwoCalls)
    .then(enters("A")).then(waits("B"))
    .then(unwinds("A")).expect(state.stage.get("B") == Inside and invariant)
    .then(unwinds("B")).expect(not(state.isHeld) and invariant)
    .then(enters("A")).expect(state.stage.get("A") == Inside and invariant)

  // The same for a lock that only runs closed sections.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:321-323
  run anUnwindWithSectionsOnlyReleasesTheLockTest = initWith(SectionsOnly)
    .then(enters("A")).then(waits("B"))
    .then(unwinds("A")).expect(state.stage.get("B") == Inside and invariant)
    .then(unwinds("B")).expect(not(state.isHeld) and invariant)
    .then(enters("A")).expect(state.way.get("A") == ByTryLock and invariant)

  // fraktor-added: nobody can enter any more.
  run mutantReturnKeepsTheLockTest = initWith(TwoCalls)
    .then(enters("A"))
    .then(mutantReturnKeepsTheLock("A")).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: nobody can enter any more.
  run mutantUnwindKeepsTheLockTest = initWith(TwoCalls)
    .then(enters("A"))
    .then(mutantUnwindKeepsTheLock("A")).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: the caller that waits is left behind.
  run mutantUnwindStrandsTheWaitingCallerTest = initWith(TwoCalls)
    .then(enters("A")).then(waits("B"))
    .then(mutantUnwindKeepsTheLock("A")).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: the caller may sleep for a lock that nobody holds.
  run mutantFreeLockIsWaitedForTest = initWith(SectionsOnly)
    .then(mutantFreeLockIsWaitedFor("A")).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: the fast path is lost.
  run mutantTwoCallsAreNotUsedTest = initWith(TwoCalls)
    .then(mutantTwoCallsAreNotUsed("A")).expect(not(waysMatchTheLock))

  // fraktor-added: two sections run at once.
  run mutantHeldLockIsEnteredTest = initWith(TwoCalls)
    .then(enters("A"))
    .then(mutantHeldLockIsEntered("B")).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: the cell does not find out whether it has to wait.
  run mutantHeldLockIsNotAskedTest = initWith(SectionsOnly)
    .then(enters("A"))
    .then(mutantHeldLockIsNotAsked("B")).expect(not(waysMatchTheLock))
}
