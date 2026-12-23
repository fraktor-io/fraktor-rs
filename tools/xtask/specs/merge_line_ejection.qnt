// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #2331: which head did the merge queue remove? GitHub does not name it. The model keeps the
// true answer beside the evidence that Merge Line can read. Every other gate is clear.
module merge_line_ejection {
  pure val COMMITS = Set(1, 2, 3)
  // Newest removals that one read returns. Older ones are cut off.
  pure val PAGE = 2
  pure val UNSEEN = -1

  type Removal = { at: int, failed: bool }
  type World = {
    clock: int,
    head: int,
    // When each commit was made and when GitHub first received it.
    committed: int -> int,
    seen: int -> int,
    history: List[Removal],
    // Truth that GitHub does not report.
    removedHead: int,
    removedAt: int,
    arms: bool,
  }
  var world: World

  // The events of the PR, for quint-connect. A tick of 0 puts two events in the same second.
  type Event = Start
    | Committed({ commit: int, at: int })
    | Pushed({ commit: int, at: int })
    | Rerun({ at: int })
    | QueueFailed({ at: int })
    | RemovedByHand({ at: int })
  var event: Event

  type Evidence = NoFailure | FailedAt(int) | HiddenBefore(int)

  pure def page(history: List[Removal]): List[Removal] =
    if (history.length() <= PAGE) history
    else history.slice(history.length() - PAGE, history.length())

  pure def evidence(history: List[Removal]): Evidence = {
    val visible = page(history)
    val last = visible.foldl(UNSEEN, (found, r) => if (r.failed) r.at else found)
    if (last != UNSEEN) FailedAt(last)
    else if (history.length() > PAGE) HiddenBefore(visible.head().at)
    else NoFailure
  }

  pure def ejected(w: World): bool = {
    val seen = w.seen.get(w.head)
    match evidence(w.history) {
      | NoFailure => false
      | FailedAt(at) => not(seen > at)
      | HiddenBefore(at) => not(seen > at)
    }
  }

  // The rule before #2331. GitHub lists a commit at the time it was made, so the head counts as
  // removed when it was made before the removal.
  pure def formerlyEjected(w: World): bool =
    w.removedHead != 0 and w.committed.get(w.head) <= w.removedAt

  pure def observe(w: World): World = { ...w, arms: not(ejected(w)) }

  pure val start = {
    clock: 0, head: 1,
    committed: COMMITS.mapBy(c => if (c == 1) 0 else UNSEEN),
    seen: COMMITS.mapBy(c => if (c == 1) 0 else UNSEEN),
    history: List(), removedHead: 0, removedAt: 0, arms: true,
  }

  action init = all { world' = start, event' = Start }

  action commit(c: int, tick: int): bool = {
    val at = world.clock + tick
    all {
      world.committed.get(c) == UNSEEN,
      world' = observe({ ...world, clock: at, committed: world.committed.set(c, at) }),
      event' = Committed({ commit: c, at: at }),
    }
  }

  // A push or a force push, also back to an earlier head.
  action push(c: int, tick: int): bool = {
    val at = world.clock + tick
    val seen = world.seen.get(c)
    all {
      c != world.head,
      world.committed.get(c) != UNSEEN,
      world' = observe({
        ...world, clock: at, head: c, seen: world.seen.set(c, if (seen == UNSEEN) at else seen)
      }),
      event' = Pushed({ commit: c, at: at }),
    }
  }

  // A rerun adds a newer check suite to the head. The earliest suite stays.
  action rerun(tick: int): bool = {
    val at = world.clock + tick
    all { world' = observe({ ...world, clock: at }), event' = Rerun({ at: at }) }
  }

  // Only an armed head is in the queue.
  action queueFails(tick: int): bool = {
    val at = world.clock + tick
    all {
      world.arms,
      world' = observe({
        ...world, clock: at, history: world.history.append({ at: at, failed: true }),
        removedHead: world.head, removedAt: at
      }),
      event' = QueueFailed({ at: at }),
    }
  }

  action removeByHand(tick: int): bool = {
    val at = world.clock + tick
    all {
      world' = observe({ ...world, clock: at, history: world.history.append({ at: at, failed: false }) }),
      event' = RemovedByHand({ at: at }),
    }
  }

  action step = {
    nondet c = COMMITS.oneOf()
    nondet tick = 0.to(1).oneOf()
    any { commit(c, tick), push(c, tick), rerun(tick), queueFails(tick), removeByHand(tick) }
  }

  val neverArmsTheRemovedHead = world.arms implies world.head != world.removedHead
  val armsEveryLaterHead =
    world.history.length() > 0 and world.seen.get(world.head) > world.history[world.history.length() - 1].at
      implies world.arms
  val armsWithoutFailure = world.removedHead == 0 and world.history.length() <= PAGE implies world.arms
  val safe = neverArmsTheRemovedHead and armsEveryLaterHead and armsWithoutFailure

  // #2300: commit, removal, push. Then back to the removed head, and on to a newer one.
  run commitRemovalPushTest = init
    .then(commit(2, 1)).then(queueFails(1)).expect(not(world.arms))
    .then(rerun(1)).expect(not(world.arms))
    .then(push(2, 1)).expect(world.arms and formerlyEjected(world))
    .then(push(1, 1)).expect(not(world.arms))
    .then(commit(3, 1)).then(push(3, 1)).expect(world.arms)

  // Two removals by hand push the failure out of the page.
  run truncatedHistoryTest = init
    .then(queueFails(1)).then(removeByHand(1)).then(removeByHand(1))
    .expect(evidence(world.history) == HiddenBefore(2) and not(world.arms))
    .then(commit(2, 1)).then(push(2, 1)).expect(world.arms)

  run sameSecondTest = init
    .then(commit(2, 1)).then(queueFails(1)).then(push(2, 0)).expect(not(world.arms))
}
