// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Condition 1 of the ownership model: the handle clones of one message
// (docs/design/issue-234-multithread-executor.md section 11.11.7, #985).
//
// A message's section runs from the `tell` until its run delivers it, or
// until the sender's thread has routed a refused message to dead letters.
// Each step of a section clones handles, walks the mailbox's way back to
// its dispatcher (an `upgrade`), or releases clones. The table of section
// 11.11.7 bounds the clones and the atomic increments (clones plus walks
// back) of each path, and every clone is released when the section ends.
//
// A handle is one `Arc`, so cloning it is one increment. A message that was
// sent without a sender holds no handle at all: whoever reads its sender names
// the dead letters then (#101). Pekko puts `system.deadLetters` into the
// envelope instead (`dispatch/AbstractDispatcher.scala:51`), which costs
// nothing where no reference is counted. Whom a reader finds is the same, and
// the contract of the message's sender says so.
//
// The Rust side reads the same numbers from the execution counts of the
// clone sites (scripts/condition_one_coverage.py). This spec keeps the
// bound as a property of the path, including the clones that a step makes
// and releases before any test could read a strong count.
//
// Pekko: no counterpart.
module condition_one_clones_impl {
  import message_sender_rules as contract from "../interface/message_sender_contract"

  // fraktor-added: a step that does nothing, from which the others are made.
  pure val NOTHING: Step = { clones: 0, upgrades: 0, releases: 0 }

  // fraktor-added: a walk from the mailbox back to its dispatcher.
  pure val WALK_BACK: Step = { ...NOTHING, upgrades: 1 }

  // fraktor-added: the way of a message through the kernel.
  // Queued: the mailbox already has a run (S1 after the first send, S3).
  // Wins: the send reserves the run (testkit, S4).
  // Pooled: the send reserves the run and hands the mailbox to the executor that
  // the mailbox knows (#101). Nothing walks back to the dispatcher. The sender
  // holds a link to that executor of its own while it uses it, because the
  // mailbox may close meanwhile. The thread that runs the mailbox takes the
  // mailbox's own link out of its slot and puts it back, which counts nothing
  // (#2480). Pekko counts no reference here (`dispatch/Dispatcher.scala:146-171`).
  // Refused: the mailbox is closed; the sender's thread routes the message
  // to dead letters with the recipient's handle (#286).
  type Path = Queued | Wins | Pooled | Refused

  // fraktor-added: what one step of a section does.
  type Step = { clones: int, upgrades: int, releases: int }

  // fraktor-added: the section under way. `taken` of its steps are done, and
  // `clones`, `upgrades` and `live` count what they did. `sections` counts the
  // sections before it, and `seen` is the state of the contract.
  type State = {
    path: Path,
    taken: int,
    clones: int,
    upgrades: int,
    live: int,
    sections: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a step that clones `n` handles.
  pure def clone(n: int): Step = { ...NOTHING, clones: n }

  // fraktor-added: a step that drops `n` handles.
  pure def release(n: int): Step = { ...NOTHING, releases: n }

  // fraktor-added: the handles that an envelope holds.
  pure def held(origin: contract::Origin): int = if (origin == contract::Nobody) 0 else 1

  // fraktor-added: the steps of a section. The dead letter of a refused message
  // names a sender, so the route clones the handle of the dead letters when the
  // envelope has none.
  pure def steps(path: Path, origin: contract::Origin): List[Step] = match path {
    | Queued => [clone(held(origin)), release(held(origin))]
    | Wins => [clone(held(origin)), clone(1), WALK_BACK, release(held(origin)), release(1)]
    | Pooled => [
        clone(held(origin)), clone(1), clone(1), release(1),
        release(held(origin)), release(1),
      ]
    | Refused => [clone(held(origin)), clone(1), clone(1 - held(origin)), release(2)]
  }

  // fraktor-added: the step that hands the message, and with it the sender, to
  // its reader.
  pure def reading(path: Path): int = match path {
    | Queued => 1
    | Wins => 3
    | Pooled => 4
    | Refused => 2
  }

  // fraktor-added: the steps that a run of the mailbox takes. The sending call
  // takes those before them, and all of them for a refused message.
  pure def deliverySteps(path: Path): int = match path {
    | Queued => 1
    | Wins => 2
    | Pooled => 2
    | Refused => 0
  }

  // fraktor-added: whom the reader finds, which is the handle of the envelope,
  // or the dead letters.
  pure def found(origin: contract::Origin): contract::Named =
    if (held(origin) == 1) contract::TheAsker else contract::DeadLetters

  // fraktor-added: the clones that section 11.11.7 allows on a path.
  pure def cloneBound(path: Path, origin: contract::Origin): int = {
    val nobody = origin == contract::Nobody
    match path {
      | Queued => if (nobody) 0 else 1
      | Wins => if (nobody) 1 else 2
      | Pooled => if (nobody) 2 else 3
      | Refused => 2
    }
  }

  // fraktor-added: the atomic increments that section 11.11.7 allows on a path.
  pure def atomicBound(path: Path, origin: contract::Origin): int = {
    val nobody = origin == contract::Nobody
    match path {
      | Queued => if (nobody) 0 else 1
      | Wins => if (nobody) 2 else 3
      | Pooled => if (nobody) 2 else 3
      | Refused => 2
    }
  }

  // fraktor-added: what `more` and the steps from `first` up to `end` do together.
  pure def between(listed: List[Step], first: int, end: int, more: Step): Step =
    listed.slice(first, end).foldl(
      more,
      (acc, s) => { clones: acc.clones + s.clones, upgrades: acc.upgrades + s.upgrades, releases: acc.releases + s.releases }
    )

  // fraktor-added: the clones, the walks back, and the handles left of a section.
  pure def totals(path: Path, origin: contract::Origin): (int, int, int) = {
    val listed = steps(path, origin)
    val sum = between(listed, 0, listed.length(), NOTHING)
    (sum.clones, sum.upgrades, sum.clones - sum.releases)
  }

  // fraktor-added: the state before the first step of a section.
  pure def begun(path: Path, origin: contract::Origin, sections: int): State = {
    path: path,
    taken: 0,
    clones: 0,
    upgrades: 0,
    live: 0,
    sections: sections,
    seen: contract::sent(contract::fresh, origin),
  }

  // fraktor-added: how many steps the section under way has.
  pure def stepCount(s: State): int = steps(s.path, s.seen.origin).length()

  // fraktor-added: how many of them the sending call takes.
  pure def sentAt(s: State): int = stepCount(s) - deliverySteps(s.path)

  // fraktor-added: the state once the steps before `target` are done, which do
  // `sum` together.
  pure def advanced(s: State, target: int, sum: Step): State = {
    val reads = s.taken <= reading(s.path) and reading(s.path) < target
    {
      ...s,
      taken: target,
      clones: s.clones + sum.clones,
      upgrades: s.upgrades + sum.upgrades,
      live: s.live + sum.clones - sum.releases,
      seen: if (reads) contract::read(s.seen, found(s.seen.origin)) else s.seen,
    }
  }

  // fraktor-added: the first section, on any path and from anyone.
  action init: bool = {
    nondet p = Set(Queued, Wins, Pooled, Refused).oneOf()
    nondet from = Set(contract::Nobody, contract::Asker).oneOf()
    state' = begun(p, from, 0)
  }

  // fraktor-added: the next section, once every step of this one is done.
  action nextSection: bool = {
    nondet p = Set(Queued, Wins, Pooled, Refused).oneOf()
    nondet from = Set(contract::Nobody, contract::Asker).oneOf()
    all {
      state.taken == stepCount(state),
      state' = begun(p, from, state.sections + 1),
    }
  }

  // fraktor-added: one step of the section. It takes the step by its index,
  // because a slice between bounds of the state is costly for `quint verify`.
  action advance: bool = all {
    state.taken < stepCount(state),
    state' = advanced(state, state.taken + 1, steps(state.path, state.seen.origin)[state.taken]),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { advance, nextSection }

  // fraktor-added: a call of the kernel, which takes several steps at once
  // (#1158). A test reads strong counts only between calls, so the replay of the
  // calls compares `live` after each of them, while `clones` and `upgrades` also
  // count what a call makes and drops before it returns. `more` is what a broken
  // kernel does besides.
  action takeTo(target: int, more: Step): bool = all {
    state.taken < target,
    state' = advanced(state, target, between(steps(state.path, state.seen.origin), state.taken, target, more)),
  }

  // fraktor-added: the send, which takes every step before the delivery. A
  // refused send ends its section here.
  action send: bool = all { state.taken == 0, takeTo(sentAt(state), NOTHING) }

  // fraktor-added: a run of the mailbox. It drops the envelope, and also the run
  // when the send reserved one.
  action deliver: bool = all { state.taken == sentAt(state), takeTo(stepCount(state), NOTHING) }

  // fraktor-added: next-state relation of the calls, for the replay.
  action call: bool = any { send, deliver, nextSection }

  // fraktor-added: first section of a negative control.
  action mutantInitQueuedFromNobody: bool = state' = begun(Queued, contract::Nobody, 0)

  // fraktor-added: first section of a negative control.
  action mutantInitQueued: bool = state' = begun(Queued, contract::Asker, 0)

  // fraktor-added: first section of a negative control.
  action mutantInitWins: bool = state' = begun(Wins, contract::Asker, 0)

  // fraktor-added: first section of a negative control.
  action mutantInitPooled: bool = state' = begun(Pooled, contract::Asker, 0)

  // fraktor-added: negative control, the kernel before #101. The envelope of a
  // message without a sender holds the dead letters.
  action mutantSendHoldsTheDeadLetters: bool = all { state.taken == 0, takeTo(sentAt(state), clone(1)) }

  // fraktor-added: negative control, the queued envelope also holds its recipient.
  action mutantSendHoldsTheRecipient: bool = all { state.taken == 0, takeTo(sentAt(state), clone(1)) }

  // fraktor-added: negative control, the run that a winning send reserved is
  // never dropped.
  action mutantDeliverKeepsTheRun: bool = all {
    state.taken == sentAt(state),
    takeTo(stepCount(state), { ...NOTHING, releases: -1 }),
  }

  // fraktor-added: the calls of the kernel that never drops the run.
  action mutantCall: bool = any { send, mutantDeliverKeepsTheRun }

  // fraktor-added: the table of section 11.11.7.
  val withinTheTable: bool = and {
    state.clones <= cloneBound(state.path, state.seen.origin),
    state.clones + state.upgrades <= atomicBound(state.path, state.seen.origin),
  }

  // fraktor-added: no clone outlives its section.
  val releasedAtTheEnd: bool = state.taken == stepCount(state) implies state.live == 0

  // fraktor-added: no clone is released twice.
  val neverNegative: bool = state.live >= 0

  // fraktor-added: what holds in every section.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    withinTheTable,
    releasedAtTheEnd,
    neverNegative,
  }

  // fraktor-added: the rows of the table.
  run tableRowsTest = init.then(all {
    assert(totals(Queued, contract::Asker) == (1, 0, 0)),
    assert(totals(Queued, contract::Nobody) == (0, 0, 0)),
    assert(totals(Wins, contract::Asker) == (2, 1, 0)),
    assert(totals(Wins, contract::Nobody) == (1, 1, 0)),
    assert(totals(Pooled, contract::Asker) == (3, 0, 0)),
    assert(totals(Pooled, contract::Nobody) == (2, 0, 0)),
    assert(totals(Refused, contract::Asker) == (2, 0, 0)),
    assert(totals(Refused, contract::Nobody) == (2, 0, 0)),
    state' = state,
  })

  // fraktor-added: a send that wins the reservation.
  run winsSectionTest = mutantInitWins
    .then(5.reps(_ => advance))
    .expect(invariant and state.clones == 2 and state.upgrades == 1 and state.live == 0)
    .then(nextSection)
    .expect(invariant)

  // fraktor-added: a send through a pool, at the bound of condition 1.
  run pooledSectionTest = mutantInitPooled
    .then(6.reps(_ => advance))
    .expect(invariant and state.clones == 3 and state.upgrades == 0 and state.live == 0)
    .then(nextSection)
    .expect(invariant)

  // fraktor-added: the negative controls break the invariant.
  run mutantRecipientTest = mutantInitQueued.then(mutantSendHoldsTheRecipient).expect(not(withinTheTable))

  // fraktor-added: the negative controls break the invariant.
  run mutantRunTest = mutantInitPooled.then(send).then(mutantDeliverKeepsTheRun).expect(not(releasedAtTheEnd))
}
