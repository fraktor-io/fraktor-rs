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
// The Rust side reads the same numbers from the execution counts of the
// clone sites (scripts/condition_one_coverage.py); this spec keeps the
// bound as a property of the path, including the clones that a step makes
// and releases before any test could read a strong count.
module condition_one_clones {
  // Queued: the mailbox already has a run (S1 after the first send, S3).
  // Wins: the send reserves the run (testkit, S4).
  // Refused: the mailbox is closed; the sender's thread routes the message
  // to dead letters with the recipient's handle (#286).
  type Path = Queued | Wins | Refused

  type Step = { clones: int, upgrades: int, releases: int }

  pure def clone(n: int): Step = { clones: n, upgrades: 0, releases: 0 }
  pure val walkBack: Step = { clones: 0, upgrades: 1, releases: 0 }
  pure def release(n: int): Step = { clones: 0, upgrades: 0, releases: n }

  // The envelope holds the sender's handle: its path and its endpoint.
  pure val tell: List[Step] = [clone(2)]

  pure def steps(path: Path): List[Step] = match path {
    | Queued => tell.concat([release(2)])
    | Wins => tell.concat([clone(1), walkBack, release(2), release(1)])
    | Refused => tell.concat([clone(2), release(4)])
  }

  pure def cloneBound(path: Path): int = match path {
    | Queued => 2
    | Wins => 3
    | Refused => 4
  }

  pure def atomicBound(path: Path): int = match path {
    | Queued => 2
    | Wins => 4
    | Refused => 4
  }

  var path: Path
  var pc: int
  var clones: int
  var upgrades: int
  var live: int
  var sections: int

  action begin(p: Path): bool = all {
    path' = p,
    pc' = 0,
    clones' = 0,
    upgrades' = 0,
    live' = 0,
  }

  action init = {
    nondet p = Set(Queued, Wins, Refused).oneOf()
    all { begin(p), sections' = 0 }
  }

  action advance = all {
    pc < steps(path).length(),
    path' = path,
    pc' = pc + 1,
    clones' = clones + steps(path)[pc].clones,
    upgrades' = upgrades + steps(path)[pc].upgrades,
    live' = live + steps(path)[pc].clones - steps(path)[pc].releases,
    sections' = sections,
  }

  action nextSection = {
    nondet p = Set(Queued, Wins, Refused).oneOf()
    all { pc == steps(path).length(), begin(p), sections' = sections + 1 }
  }

  action step = any { advance, nextSection }

  // The calls of the kernel, each of which takes several steps at once
  // (#1158). A send (`tell` with a clone of the sender) takes every step
  // before the delivery. A delivery (a run of the mailbox) drops the
  // envelope, and also the run when the send reserved one. A refused send
  // ends its section inside the sending call. A test reads strong counts only
  // between calls, so the replay of these actions compares `live` after each
  // call, while `clones` and `upgrades` also count what a call makes and
  // drops before it returns.
  pure def deliverySteps(path: Path): int = match path {
    | Queued => 1
    | Wins => 2
    | Refused => 0
  }

  pure def sendSteps(path: Path): int = steps(path).length() - deliverySteps(path)

  pure def stepsBetween(path: Path, first: int, last: int): Step =
    steps(path).slice(first, last).foldl(
      { clones: 0, upgrades: 0, releases: 0 },
      (acc, s) => { clones: acc.clones + s.clones, upgrades: acc.upgrades + s.upgrades, releases: acc.releases + s.releases }
    )

  action takeTo(target: int): bool = {
    val taken = stepsBetween(path, pc, target)
    all {
      pc < target,
      target <= steps(path).length(),
      path' = path,
      pc' = target,
      clones' = clones + taken.clones,
      upgrades' = upgrades + taken.upgrades,
      live' = live + taken.clones - taken.releases,
      sections' = sections,
    }
  }

  action send = all { pc == 0, takeTo(sendSteps(path)) }
  action deliver = all { pc == sendSteps(path), takeTo(steps(path).length()) }

  action initAs(p: Path): bool = all { begin(p), sections' = 0 }
  action nextSectionAs(p: Path): bool = all { pc == steps(path).length(), begin(p), sections' = sections + 1 }
  action initWins = initAs(Wins)
  action initQueued = initAs(Queued)
  action initRefused = initAs(Refused)
  action nextWins = nextSectionAs(Wins)
  action nextQueued = nextSectionAs(Queued)
  action nextRefused = nextSectionAs(Refused)

  val withinTheTable = clones <= cloneBound(path) and clones + upgrades <= atomicBound(path)
  val releasedAtTheEnd = pc == steps(path).length() implies live == 0
  val neverNegative = live >= 0

  val invariant = withinTheTable and releasedAtTheEnd and neverNegative

  pure def totals(path: Path): (int, int, int) =
    steps(path).foldl((0, 0, 0), (acc, s) => (acc._1 + s.clones, acc._2 + s.upgrades, acc._3 + s.clones - s.releases))

  run tableRowsTest = all {
    assert(totals(Queued) == (2, 0, 0)),
    assert(totals(Wins) == (3, 1, 0)),
    assert(totals(Refused) == (4, 0, 0)),
  }

  // The runs the kernel-source replay takes call by call.
  run winsSectionsTest =
    initWins
      .then(send).expect(invariant and live == 3)
      .then(deliver).expect(invariant and live == 0 and clones == 3 and upgrades == 1)
      .then(nextWins)
      .then(send).expect(invariant and live == 3)
      .then(deliver).expect(invariant and live == 0 and sections == 1)

  run queuedSectionTest =
    initQueued
      .then(send).expect(invariant and live == 2)
      .then(deliver).expect(invariant and live == 0 and clones == 2)

  run refusedSectionsTest =
    initRefused
      .then(send).expect(invariant and live == 0 and clones == 4)
      .then(nextRefused)
      .then(send).expect(invariant and live == 0 and sections == 1)

  run everyPathTest =
    initWins
      .then(send)
      .then(deliver)
      .then(nextQueued)
      .then(send)
      .then(deliver)
      .then(nextRefused)
      .then(send).expect(invariant and live == 0 and sections == 2)

  run winsSectionTest =
    all { begin(Wins), sections' = 0 }
      .then(5.reps(_ => advance))
      .then(all { assert(invariant), assert(clones == 3), assert(upgrades == 1), assert(live == 0), nextSection })
}
