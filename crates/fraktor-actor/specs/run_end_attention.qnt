// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of the settle at the end of a run, which reads whether
// anything was asked for before it takes the executor's lock (#2323).
//
// A run enters and leaves its frame in a section of the executor's lock
// (`InRunGuard::try_enter`, `InRunGuard::leave`), where it also counts the
// active runs. After it leaves, it settles the system
// (`finish_requested_fatal_shutdown`, `settle_termination`): it reads the
// attention (`SettleAttention::needs_settle`) and, only when it is raised,
// decides in a section of the lock (`TerminationSettleDecision::decide`). A
// request to end the system (`SystemLifecycle::request_end`, `reserve`,
// `request_fatal_shutdown`) raises the attention in the same section of the
// lock as the request, and the requester settles after it, as every caller
// of the system does on return (`Executor::lend`) and as a pool thread does
// once it drains the task the request handed it.
//
// The attention may be read lowered while another thread asks for the end.
// That read is safe because the run left its frame before the read: a
// request after the leave sees the run gone and drives the end itself, and
// a request before it is seen by the read, since both happen under the
// same lock. These must hold:
// - A run reads the attention after it leaves its frame
//   (`checkBeforeLeave` reads it before, in the frame).
// - The request raises the attention in its own section of the lock
//   (`raiseLate` raises it in a later section).
//
// The three Rust-specific transitions:
// - in-flight: a run that has left its frame and not settled yet
//   (`settle1`, `settle2`) is the window of the race, and the requester
//   may act inside it.
// - an unrun `Drop`: a run that unwinds leaves its frame from the guard's
//   `Drop` as `leave` does; the unwind reaches the fatal shutdown, which
//   raises the attention itself (`request_fatal_shutdown`). The model's
//   `leaveRun` stands for both ways out.
// - re-entry: a run nested in a run of the same thread (depth 2) settles
//   while the outer one still counts, and its decision is idle; the outer
//   run's settle drives the end.
//
// Pekko v2.0.0 ends a run without touching the system's tables
// (`Mailbox.scala:262-272`) and completes `terminate` on its dispatcher
// threads (`ActorSystem.scala:1120-1148`). The invariant states that a
// requested end is never left with nobody to drive it.

module run_end_attention {
  // The action a step took, with the thread it took it on, for the replay
  // (`mbt::actionTaken` as a sum type).
  type Step =
    | Init
    | StartRun({ t: int })
    | Peek({ t: int })
    | LeaveRun({ t: int })
    | SettleAfterRun({ t: int })
    | RequestEnd
    | RaiseAttention
    | RequesterSettles
    | Stutter

  var mode: str
  // The runs in their frames, across threads.
  var activeRuns: int
  // The nesting depth of each thread's runs.
  var depth1: int
  var depth2: int
  // Whether each thread has left a frame and still has to settle.
  var settle1: bool
  var settle2: bool
  // `checkBeforeLeave`: whether each thread read the attention in its frame,
  // and what it read.
  var peeked1: bool
  var peeked2: bool
  var snap1: bool
  var snap2: bool
  // Whether the end has been asked for, and whether the attention says so.
  var endRequested: bool
  var attention: bool
  // The requester: 0 before its request, 1 after it (it still settles),
  // 2 once it has settled. `raiseLate` adds 3: requested, not yet raised.
  var requester: int
  // Whether a settle has driven the end.
  var driven: bool
  var lastAction: str
  var lastDecision: str
  var lastStep: Step

  pure val MAX_DEPTH = 2

  def depthOf(t: int): int = if (t == 1) depth1 else depth2

  def settleOf(t: int): bool = if (t == 1) settle1 else settle2

  def peekedOf(t: int): bool = if (t == 1) peeked1 else peeked2

  def snapOf(t: int): bool = if (t == 1) snap1 else snap2

  action keepPeeks = all {
    peeked1' = peeked1,
    peeked2' = peeked2,
    snap1' = snap1,
    snap2' = snap2,
  }

  action initWith(m: str): bool = all {
    mode' = m,
    activeRuns' = 0,
    depth1' = 0,
    depth2' = 0,
    settle1' = false,
    settle2' = false,
    peeked1' = false,
    peeked2' = false,
    snap1' = false,
    snap2' = false,
    endRequested' = false,
    attention' = false,
    requester' = 0,
    driven' = false,
    lastAction' = "init",
    lastStep' = Init,
    lastDecision' = "none",
  }

  action init = initWith("fixed")

  action initCheckBeforeLeave = initWith("checkBeforeLeave")

  action initRaiseLate = initWith("raiseLate")

  // A thread enters a run, nested in its own run when it has one.
  action startRun(t: int): bool = all {
    depthOf(t) < MAX_DEPTH,
    not(settleOf(t)),
    not(peekedOf(t)),
    mode' = mode,
    activeRuns' = activeRuns + 1,
    depth1' = if (t == 1) depth1 + 1 else depth1,
    depth2' = if (t == 2) depth2 + 1 else depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepPeeks,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "startRun",
    lastStep' = StartRun({ t: t }),
    lastDecision' = "none",
  }

  // `checkBeforeLeave`: the run reads the attention while it is still in
  // its frame.
  action peek(t: int): bool = all {
    mode == "checkBeforeLeave",
    depthOf(t) > 0,
    not(settleOf(t)),
    not(peekedOf(t)),
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    peeked1' = if (t == 1) true else peeked1,
    peeked2' = if (t == 2) true else peeked2,
    snap1' = if (t == 1) attention else snap1,
    snap2' = if (t == 2) attention else snap2,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "peek",
    lastStep' = Peek({ t: t }),
    lastDecision' = "none",
  }

  // The run leaves its frame in a section of the lock.
  action leaveRun(t: int): bool = all {
    depthOf(t) > 0,
    not(settleOf(t)),
    mode != "checkBeforeLeave" or peekedOf(t),
    mode' = mode,
    activeRuns' = activeRuns - 1,
    depth1' = if (t == 1) depth1 - 1 else depth1,
    depth2' = if (t == 2) depth2 - 1 else depth2,
    settle1' = if (t == 1) true else settle1,
    settle2' = if (t == 2) true else settle2,
    keepPeeks,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "leaveRun",
    lastStep' = LeaveRun({ t: t }),
    lastDecision' = "none",
  }

  // The settle's decision: skipped when the attention it read is lowered,
  // else the locked decision of `TerminationSettleDecision::decide` for an
  // end that is asked for (`AdvanceEnd`) or not (`Idle`).
  def decision(seen: bool): str =
    if (not(seen)) "Skipped"
    else if (endRequested and activeRuns == 0 and not(driven)) "Drive"
    else "Idle"

  // A run that left its frame settles.
  action settleAfterRun(t: int): bool = all {
    settleOf(t),
    val seen = if (mode == "checkBeforeLeave") snapOf(t) else attention
    val d = decision(seen)
    all {
      mode' = mode,
      activeRuns' = activeRuns,
      depth1' = depth1,
      depth2' = depth2,
      settle1' = if (t == 1) false else settle1,
      settle2' = if (t == 2) false else settle2,
      peeked1' = if (t == 1) false else peeked1,
      peeked2' = if (t == 2) false else peeked2,
      snap1' = if (t == 1) false else snap1,
      snap2' = if (t == 2) false else snap2,
      endRequested' = endRequested,
      attention' = attention,
      requester' = requester,
      driven' = if (d == "Drive") true else driven,
      lastAction' = "settleAfterRun",
      lastStep' = SettleAfterRun({ t: t }),
      lastDecision' = d,
    }
  }

  // The requester asks for the end; the attention is raised in the same
  // section of the lock, or in a later one under `raiseLate`.
  action requestEnd = all {
    requester == 0,
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepPeeks,
    endRequested' = true,
    attention' = mode != "raiseLate",
    requester' = if (mode == "raiseLate") 3 else 1,
    driven' = driven,
    lastAction' = "requestEnd",
    lastStep' = RequestEnd,
    lastDecision' = "none",
  }

  // `raiseLate`: the attention is raised after the request's section.
  action raiseAttention = all {
    requester == 4,
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepPeeks,
    endRequested' = endRequested,
    attention' = true,
    requester' = 2,
    driven' = driven,
    lastAction' = "raiseAttention",
    lastStep' = RaiseAttention,
    lastDecision' = "none",
  }

  // The requester settles once it has asked for the end.
  action requesterSettles = all {
    requester == 1 or requester == 3,
    val d = decision(attention)
    all {
      mode' = mode,
      activeRuns' = activeRuns,
      depth1' = depth1,
      depth2' = depth2,
      settle1' = settle1,
      settle2' = settle2,
      keepPeeks,
      endRequested' = endRequested,
      attention' = attention,
      requester' = if (requester == 3) 4 else 2,
      driven' = if (d == "Drive") true else driven,
      lastAction' = "requesterSettles",
      lastStep' = RequesterSettles,
      lastDecision' = d,
    }
  }

  action stutter = all {
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepPeeks,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "stutter",
    lastStep' = Stutter,
    lastDecision' = "none",
  }

  action step = any {
    nondet t = oneOf(Set(1, 2))
    any {
      startRun(t),
      peek(t),
      leaveRun(t),
      settleAfterRun(t),
    },
    requestEnd,
    raiseAttention,
    requesterSettles,
    stutter,
  }

  // Every thread is out of its runs and has settled, and the requester has
  // settled and raised the attention.
  val quiet =
    depth1 == 0 and depth2 == 0 and not(settle1) and not(settle2) and requester == 2

  // A requested end is never left with nobody to drive it.
  val noStrandedEnd = (endRequested and quiet) implies driven

  // The count of active runs is the runs in their frames.
  val runsMatchFrames = activeRuns == depth1 + depth2

  // Once the requester has settled, the attention announces the end.
  val requestAnnounced = (endRequested and requester == 2) implies attention

  val invariant = noStrandedEnd and runsMatchFrames and requestAnnounced

  // A run in its frame when the end is asked for: the requester's settle is
  // idle, and the run's settle after it leaves reads the raised attention
  // and drives the end.
  run fixedRunInFrameDrivesTheEndTest =
    init
      .then(startRun(1))
      .then(requestEnd).expect(attention and invariant)
      .then(requesterSettles).expect(lastDecision == "Idle" and not(driven) and invariant)
      .then(leaveRun(1)).expect(settle1 and invariant)
      .then(settleAfterRun(1)).expect(lastDecision == "Drive" and driven and invariant)

  // A run that read the lowered attention before the request skips; the
  // request comes after its leave, so the requester drives.
  run fixedSkippedRunLeavesTheEndToTheRequesterTest =
    init
      .then(startRun(2))
      .then(leaveRun(2))
      .then(settleAfterRun(2)).expect(lastDecision == "Skipped" and invariant)
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Drive" and driven and invariant)

  // The request in the window between a leave and its settle: the requester
  // sees the run gone and drives.
  run fixedRequestInFlightDrivesTheEndTest =
    init
      .then(startRun(1))
      .then(leaveRun(1))
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Drive" and driven and invariant)
      .then(settleAfterRun(1)).expect(lastDecision == "Idle" and invariant)

  // A nested run settles while the outer run still counts; the outer run's
  // settle drives the end.
  run fixedNestedRunLeavesTheEndToTheOuterRunTest =
    init
      .then(startRun(1))
      .then(startRun(1))
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Idle")
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Idle" and not(driven) and invariant)
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Drive" and driven and invariant)

  // Negative control: a run that reads the attention in its frame misses a
  // request made before it leaves, and the end is stranded.
  run checkBeforeLeaveStrandsTheEndTest =
    initCheckBeforeLeave
      .then(startRun(1))
      .then(peek(1)).expect(not(snap1))
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Idle")
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Skipped" and not(driven) and not(invariant))

  // Negative control: an attention raised after the request's section lets
  // the requester's own settle skip, and the end is stranded.
  run raiseLateStrandsTheEndTest =
    initRaiseLate
      .then(requestEnd).expect(endRequested and not(attention))
      .then(requesterSettles).expect(lastDecision == "Skipped")
      .then(raiseAttention).expect(attention and not(driven) and not(invariant))
}
