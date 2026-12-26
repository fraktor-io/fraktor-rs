// spec-kind: impl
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
// clone sites (scripts/condition_one_coverage.py); this spec keeps the
// bound as a property of the path, including the clones that a step makes
// and releases before any test could read a strong count.
module condition_one_clones {
  import message_sender_rules as contract from "../interface/message_sender_contract"

  // Queued: the mailbox already has a run (S1 after the first send, S3).
  // Wins: the send reserves the run (testkit, S4).
  // Pooled: the send reserves the run and hands the mailbox to the executor that
  // the mailbox knows (#101). Nothing walks back to the dispatcher. The sender
  // and the thread that runs the mailbox each hold the link to that executor
  // while they use it, because the mailbox may close meanwhile. The run holds
  // its handle of the link until it is over. Pekko counts no reference here
  // (`dispatch/Dispatcher.scala:146-171`).
  // Refused: the mailbox is closed; the sender's thread routes the message
  // to dead letters with the recipient's handle (#286).
  type Path = Queued | Wins | Pooled | Refused

  type Step = { clones: int, upgrades: int, releases: int }

  pure def clone(n: int): Step = { clones: n, upgrades: 0, releases: 0 }
  pure val walkBack: Step = { clones: 0, upgrades: 1, releases: 0 }
  pure def release(n: int): Step = { clones: 0, upgrades: 0, releases: n }

  // The handles that an envelope holds.
  pure def held(origin: contract::Origin): int = if (origin == contract::Nobody) 0 else 1

  // The dead letter of a refused message names a sender, so the route clones
  // the handle of the dead letters when the envelope has none.
  pure def steps(path: Path, origin: contract::Origin): List[Step] = match path {
    | Queued => [clone(held(origin)), release(held(origin))]
    | Wins => [clone(held(origin)), clone(1), walkBack, release(held(origin)), release(1)]
    | Pooled => [
        clone(held(origin)), clone(1), clone(1), release(1),
        clone(1), release(held(origin)), release(1), release(1),
      ]
    | Refused => [clone(held(origin)), clone(1), clone(1 - held(origin)), release(2)]
  }

  // The step that hands the message, and with it the sender, to its reader.
  pure def reading(path: Path): int = match path {
    | Queued => 1
    | Wins => 3
    | Pooled => 5
    | Refused => 2
  }

  // Whom the reader finds: the handle of the envelope, or the dead letters.
  pure def found(origin: contract::Origin): contract::Named =
    if (held(origin) == 1) contract::TheAsker else contract::DeadLetters

  pure def cloneBound(path: Path, origin: contract::Origin): int = {
    val nobody = origin == contract::Nobody
    match path {
      | Queued => if (nobody) 0 else 1
      | Wins => if (nobody) 1 else 2
      | Pooled => if (nobody) 3 else 4
      | Refused => 2
    }
  }

  pure def atomicBound(path: Path, origin: contract::Origin): int = {
    val nobody = origin == contract::Nobody
    match path {
      | Queued => if (nobody) 0 else 1
      | Wins => if (nobody) 2 else 3
      | Pooled => if (nobody) 3 else 4
      | Refused => 2
    }
  }

  var path: Path
  var pc: int
  var clones: int
  var upgrades: int
  var live: int
  var sections: int
  var seen: contract::Contract

  val origin = seen.origin
  val last = steps(path, origin).length()

  action begin(p: Path, from: contract::Origin): bool = all {
    path' = p,
    pc' = 0,
    clones' = 0,
    upgrades' = 0,
    live' = 0,
    seen' = contract::sent(contract::fresh, from),
  }

  action init = {
    nondet p = Set(Queued, Wins, Pooled, Refused).oneOf()
    nondet from = Set(contract::Nobody, contract::Asker).oneOf()
    all { begin(p, from), sections' = 0 }
  }

  action nextSection = {
    nondet p = Set(Queued, Wins, Pooled, Refused).oneOf()
    nondet from = Set(contract::Nobody, contract::Asker).oneOf()
    all { pc == last, begin(p, from), sections' = sections + 1 }
  }

  action advance = {
    val taken = steps(path, origin)[pc]
    all {
      pc < last,
      path' = path,
      pc' = pc + 1,
      clones' = clones + taken.clones,
      upgrades' = upgrades + taken.upgrades,
      live' = live + taken.clones - taken.releases,
      sections' = sections,
      seen' = if (pc == reading(path)) contract::read(seen, found(origin)) else seen,
    }
  }

  action step = any { advance, nextSection }

  // The first sections of the broken walks below.
  action initQueuedFromNobody = all { begin(Queued, contract::Nobody), sections' = 0 }
  action initQueued = all { begin(Queued, contract::Asker), sections' = 0 }
  action initWins = all { begin(Wins, contract::Asker), sections' = 0 }
  action initPooled = all { begin(Pooled, contract::Asker), sections' = 0 }

  // The calls of the kernel, each of which takes several steps at once
  // (#1158). A send takes every step before the delivery. A delivery (a run of
  // the mailbox) drops the envelope, and also the run when the send reserved
  // one. A refused send ends its section inside the sending call. A test reads
  // strong counts only between calls, so the replay of these actions compares
  // `live` after each call, while `clones` and `upgrades` also count what a
  // call makes and drops before it returns.
  pure def deliverySteps(p: Path): int = match p {
    | Queued => 1
    | Wins => 2
    | Pooled => 4
    | Refused => 0
  }

  val sent = last - deliverySteps(path)

  pure def between(all_steps: List[Step], first: int, end: int): Step =
    all_steps.slice(first, end).foldl(
      { clones: 0, upgrades: 0, releases: 0 },
      (acc, s) => { clones: acc.clones + s.clones, upgrades: acc.upgrades + s.upgrades, releases: acc.releases + s.releases }
    )

  // Takes the steps up to `target`, and `more` that a broken kernel would take.
  action takeTo(target: int, more: Step): bool = {
    val taken = between(steps(path, origin), pc, target)
    all {
      pc < target,
      path' = path,
      pc' = target,
      clones' = clones + taken.clones + more.clones,
      upgrades' = upgrades + taken.upgrades + more.upgrades,
      live' = live + taken.clones - taken.releases + more.clones - more.releases,
      sections' = sections,
      seen' = if (pc <= reading(path) and reading(path) < target) contract::read(seen, found(origin)) else seen,
    }
  }

  action send = all { pc == 0, takeTo(sent, clone(0)) }

  action deliver = all { pc == sent, takeTo(last, clone(0)) }

  action call = any { send, deliver, nextSection }

  invariant contractKept = contract::contractHolds(seen)

  val withinTheTable = clones <= cloneBound(path, origin) and clones + upgrades <= atomicBound(path, origin)
  val releasedAtTheEnd = pc == last implies live == 0
  val neverNegative = live >= 0

  val invariant = and { contractKept, withinTheTable, releasedAtTheEnd, neverNegative }

  pure def totals(p: Path, from: contract::Origin): (int, int, int) = {
    val sum = between(steps(p, from), 0, steps(p, from).length())
    (sum.clones, sum.upgrades, sum.clones - sum.releases)
  }

  run tableRowsTest = all {
    assert(totals(Queued, contract::Asker) == (1, 0, 0)),
    assert(totals(Queued, contract::Nobody) == (0, 0, 0)),
    assert(totals(Wins, contract::Asker) == (2, 1, 0)),
    assert(totals(Wins, contract::Nobody) == (1, 1, 0)),
    assert(totals(Pooled, contract::Asker) == (4, 0, 0)),
    assert(totals(Pooled, contract::Nobody) == (3, 0, 0)),
    assert(totals(Refused, contract::Asker) == (2, 0, 0)),
    assert(totals(Refused, contract::Nobody) == (2, 0, 0)),
  }

  run winsSectionTest =
    all { begin(Wins, contract::Asker), sections' = 0 }
      .then(5.reps(_ => advance))
      .then(all { assert(invariant), assert(clones == 2), assert(upgrades == 1), assert(live == 0), nextSection })
      .expect(invariant)
}

// Broken kernels. Each walk takes the broken call, which the replay has to
// refuse.
module condition_one_clones_mutants {
  import condition_one_clones.*

  // The kernel before #101: the envelope of a message without a sender holds
  // the dead letters.
  action mutantSendHoldsTheDeadLetters = all { pc == 0, takeTo(sent, clone(1)) }

  // The queued envelope also holds its recipient.
  action mutantSendHoldsTheRecipient = all { pc == 0, takeTo(sent, clone(1)) }

  // The run that a winning send reserved is never dropped.
  action mutantDeliverKeepsTheRun = all { pc == sent, takeTo(last, { clones: 0, upgrades: 0, releases: -1 }) }

  action callKeepingTheRun = any { send, mutantDeliverKeepsTheRun }
}
