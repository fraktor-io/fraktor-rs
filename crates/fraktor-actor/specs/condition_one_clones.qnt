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

  run winsSectionTest =
    all { begin(Wins), sections' = 0 }
      .then(5.reps(_ => advance))
      .then(all { assert(invariant), assert(clones == 3), assert(upgrades == 1), assert(live == 0), nextSection })
}
