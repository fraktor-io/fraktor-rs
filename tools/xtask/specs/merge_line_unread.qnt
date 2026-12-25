// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #2289: GitHub gives an incomplete answer for one pull request. Which others may Merge Line arm?
// Every gate that is not about reading is clear: each pull request is green and mergeable, and the
// number of a pull request is its place in the line.
module merge_line_unread {
  pure val PULLS = 1.to(3)

  // What GitHub answers during one pass. `shared` covers the list and the required checks.
  type Input = { stage: int, incomplete: Set[int], queued: Set[int], shared: bool }
  type Outcome = { armed: Set[int], leftOut: Set[int], stopped: bool }

  pure val noOutcome: Outcome = { armed: Set(), leftOut: Set(), stopped: false }
  pure val quiet: Input = { stage: 2, incomplete: Set(), queued: Set(), shared: true }

  type Phase = Reading | Arming | Done
  var phase: Phase
  var input: Input
  // The next pull request to read or to arm.
  var position: int
  var unread: Set[int]
  var outcome: Outcome

  // The events of a pass, for quint-connect.
  type Event = Idle
    | Started(Input)
    | PullRead({ pull: int })
    | PullConsidered({ pull: int })
    | Finished
  var event: Event

  action init = all {
    phase' = Done, input' = quiet, position' = 1, unread' = Set(), outcome' = noOutcome, event' = Idle,
  }

  action start(answers: Input): bool = all {
    phase == Done,
    phase' = Reading, input' = answers, position' = 1, unread' = Set(), outcome' = noOutcome,
    event' = Started(answers),
  }

  // Stage 1 lets only the first pull request of the line move, and an unread one has no known place.
  action read = all {
    phase == Reading, input.shared, position <= 3,
    val incomplete = input.incomplete.contains(position)
    val stops = incomplete and input.stage == 1
    all {
      phase' = if (stops) Done else Reading,
      outcome' = if (stops) { ...noOutcome, stopped: true } else outcome,
      event' = if (stops) Finished else PullRead({ pull: position }),
      unread' = if (incomplete) unread.union(Set(position)) else unread,
    },
    position' = position + 1, input' = input,
  }

  action sharedReadFails = all {
    phase == Reading, not(input.shared),
    phase' = Done, outcome' = { ...noOutcome, stopped: true }, event' = Finished,
    position' = position, unread' = unread, input' = input,
  }

  action beginArming = all {
    phase == Reading, position > 3,
    phase' = Arming, position' = 1, event' = Idle,
    outcome' = outcome, unread' = unread, input' = input,
  }

  pure def mayArm(pull: int, answers: Input, left: Set[int], armed: Set[int]): bool = and {
    not(left.contains(pull)),
    not(answers.queued.contains(pull)),
    answers.stage == 1 implies answers.queued == Set() and armed == Set(),
  }

  action consider = all {
    phase == Arming, position <= 3,
    outcome' = if (mayArm(position, input, unread, outcome.armed))
      { ...outcome, armed: outcome.armed.union(Set(position)) } else outcome,
    event' = PullConsidered({ pull: position }),
    phase' = phase, position' = position + 1, unread' = unread, input' = input,
  }

  action finish = all {
    phase == Arming, position > 3,
    phase' = Done, outcome' = { ...outcome, leftOut: unread }, event' = Finished,
    position' = position, unread' = unread, input' = input,
  }

  action step = {
    nondet stage = Set(1, 2).oneOf()
    nondet incomplete = PULLS.powerset().oneOf()
    nondet queued = PULLS.powerset().oneOf()
    nondet shared = Set(true, false).oneOf()
    any {
      start({ stage: stage, incomplete: incomplete, queued: queued, shared: shared }),
      read, sharedReadFails, beginArming, consider, finish,
    }
  }

  val neverArmsUnread = outcome.armed.intersect(input.incomplete) == Set()
  val neverArmsAfterAStop = outcome.stopped implies outcome.armed == Set()
  val sharedFailureStops = phase == Done and not(input.shared) implies outcome.stopped
  // The first pull request of the line is the only one that stage 1 may arm.
  val stageOneKeepsTheOrder = input.stage == 1 implies outcome.armed.subseteq(Set(1))
  // In stage 2 only the incomplete pull requests miss the pass, and the report names them.
  val othersMove = phase == Done and input.stage == 2 and input.shared and event == Finished implies and {
    not(outcome.stopped),
    outcome.armed == PULLS.exclude(input.incomplete).exclude(input.queued),
    outcome.leftOut == input.incomplete,
  }
  val safe = and { neverArmsUnread, neverArmsAfterAStop, sharedFailureStops, stageOneKeepsTheOrder, othersMove }

  action pass(answers: Input): bool = start(answers).then(read).then(read).then(read)
    .then(beginArming).then(consider).then(consider).then(consider).then(finish)

  // #2272 had just received a push, and #2282 was green and had to wait for the next pass.
  run othersMoveTest = init
    .then(pass({ ...quiet, incomplete: Set(1) })).expect(outcome.armed == Set(2, 3))
    .then(pass({ ...quiet, incomplete: Set(2) })).expect(outcome.armed == Set(1, 3))
    .then(pass({ ...quiet, incomplete: Set(1, 2, 3) })).expect(outcome.armed == Set())
    .then(pass({ ...quiet, incomplete: Set(2), queued: Set(1, 2) })).expect(outcome.armed == Set(3))
    .then(pass(quiet)).expect(outcome == { ...noOutcome, armed: PULLS })

  run stageOneTest = init
    .then(pass({ ...quiet, stage: 1 })).expect(outcome == { ...noOutcome, armed: Set(1) })
    .then(pass({ ...quiet, stage: 1, queued: Set(3) })).expect(outcome == noOutcome)
    .then(start({ ...quiet, stage: 1, incomplete: Set(1) })).then(read)
    .expect(outcome == { ...noOutcome, stopped: true })
    .then(start({ ...quiet, stage: 1, incomplete: Set(3), queued: Set(3) })).then(read).then(read).then(read)
    .expect(outcome == { ...noOutcome, stopped: true })

  run sharedFailureTest = init
    .then(start({ ...quiet, shared: false })).then(sharedReadFails)
    .expect(outcome == { ...noOutcome, stopped: true })
    .then(start({ ...quiet, incomplete: Set(2), shared: false })).then(sharedReadFails)
    .expect(outcome == { ...noOutcome, stopped: true })
}
