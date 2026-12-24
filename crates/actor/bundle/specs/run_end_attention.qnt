// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of what a run owes the system once it has ended, which
// reads whether anything was asked for before it takes the executor's lock
// (#2323, #94).
//
// A run enters and leaves its frame in a section of the executor's lock
// (`InRunGuard::try_enter`, `InRunGuard::leave`), where it also counts the
// active runs. After it leaves, it reads the attention
// (`SettleAttention::needs_settle`) and goes on only when it is raised:
// - It settles the system (`finish_requested_fatal_shutdown`,
//   `settle_termination`), which decides in a section of the lock
//   (`TerminationSettleDecision::decide`).
// - The outermost run of a pool thread then hands the envelopes waiting at
//   the boundary to the pool once the end is asked for
//   (`hand_boundary_to_pool`). What the library itself sends never waits
//   there: it goes to the pool at once, before and after the end is asked
//   for (`deliver_on_pool`, #2395, `pooled_boundary_delivery.qnt`). The
//   `boundary` of this model holds only what a caller's own transport posts
//   straight to the boundary, which the end may wait for.
//
// A request to end the system (`SystemLifecycle::request_end`, `reserve`,
// `request_fatal_shutdown`) raises the attention in the same section of the
// lock as the request, and the requester settles after it, as every caller
// of the system does on return (`Executor::lend`) and as a pool thread does
// once it drains the task the request handed it, which hands the boundary
// over as well. The close of the system raises the attention too
// (`SharedTables::close_routes`), for what a close leaves to the call that
// drove it; the model ends before the close.
//
// The attention may be read lowered while another thread asks for the end.
// That read is safe because the run left its frame before the read: a
// request after the leave sees the run gone, so the requester drives the end
// and hands over what the run posted, and a request before it is seen by the
// read, since both happen under the same lock. These must hold:
// - A run reads the attention after it leaves its frame, for its settle
//   (`checkBeforeLeave` reads it before, in the frame) and for the boundary
//   (`handOverBeforeLeave`).
// - The request raises the attention in its own section of the lock
//   (`raiseLate` raises it in a later section).
//
// The three Rust-specific transitions:
// - in-flight: a run that has left its frame and has not settled or handed
//   the boundary over yet (`settle1`, `hand1` and their twins) is the window
//   of the race, and the requester may act inside it.
// - an unrun `Drop`: a run that unwinds leaves its frame from the guard's
//   `Drop` as `leave` does; the unwind reaches the fatal shutdown, which
//   raises the attention itself (`request_fatal_shutdown`). The model's
//   `leaveRun` stands for both ways out.
// - re-entry: a run nested in a run of the same thread (depth 2), as when an
//   actor drives its own system, settles while the outer one still counts,
//   and its decision is idle; the outer run's settle drives the end.
//
// Pekko v2.0.0 ends a run without touching the system's tables
// (`Mailbox.scala:262-272`) and completes `terminate` on its dispatcher
// threads (`ActorSystem.scala:1120-1148`). The invariant states that a
// requested end is never left with nobody to drive it, and an envelope the
// end may wait for never with nobody to hand it over.

module run_end_attention {
  // The action a step took, with the thread it took it on, for the replay
  // (`mbt::actionTaken` as a sum type).
  type Step =
    | Init
    | StartRun({ t: int })
    | PostEnvelope({ t: int })
    | Peek({ t: int })
    | LeaveRun({ t: int })
    | SettleAfterRun({ t: int })
    | HandOver({ t: int })
    | RequestEnd
    | RaiseAttention
    | RequesterSettles
    | RequesterHandsOver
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
  // Whether each thread has settled after its outermost run and still has to
  // hand the boundary over.
  var hand1: bool
  var hand2: bool
  // Whether an envelope waits at the boundary.
  var waiting: bool
  // `checkBeforeLeave` and `handOverBeforeLeave`: whether each thread read
  // the attention in its frame, and what it read.
  var peeked1: bool
  var peeked2: bool
  var snap1: bool
  var snap2: bool
  // Whether the end has been asked for, and whether the attention says so.
  var endRequested: bool
  var attention: bool
  // The requester: 0 before its request, 1 after it (it still settles), 2
  // once it has settled (it still hands the boundary over), 3 once it is done.
  var requester: int
  // Whether a settle has driven the end.
  var driven: bool
  var lastAction: str
  var lastDecision: str
  var lastStep: Step

  pure val MAX_DEPTH = 2

  def depthOf(t: int): int = if (t == 1) depth1 else depth2

  def settleOf(t: int): bool = if (t == 1) settle1 else settle2

  def handOf(t: int): bool = if (t == 1) hand1 else hand2

  // Whether thread `t` is in a run, and not on its way out of one.
  def inRun(t: int): bool = depthOf(t) > 0 and not(settleOf(t)) and not(handOf(t))

  def peekedOf(t: int): bool = if (t == 1) peeked1 else peeked2

  def snapOf(t: int): bool = if (t == 1) snap1 else snap2

  val peeksInFrame = mode == "checkBeforeLeave" or mode == "handOverBeforeLeave"

  action keepPeeks = all {
    peeked1' = peeked1,
    peeked2' = peeked2,
    snap1' = snap1,
    snap2' = snap2,
  }

  action keepBoundary = all {
    hand1' = hand1,
    hand2' = hand2,
    waiting' = waiting,
  }

  action initWith(m: str): bool = all {
    mode' = m,
    activeRuns' = 0,
    depth1' = 0,
    depth2' = 0,
    settle1' = false,
    settle2' = false,
    hand1' = false,
    hand2' = false,
    waiting' = false,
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

  action initHandOverBeforeLeave = initWith("handOverBeforeLeave")

  action initRaiseLate = initWith("raiseLate")

  // A thread enters a run, nested in its own run when it has one.
  action startRun(t: int): bool = all {
    depthOf(t) < MAX_DEPTH,
    not(settleOf(t)),
    not(handOf(t)),
    not(peekedOf(t)),
    mode' = mode,
    activeRuns' = activeRuns + 1,
    depth1' = if (t == 1) depth1 + 1 else depth1,
    depth2' = if (t == 2) depth2 + 1 else depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepBoundary,
    keepPeeks,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "startRun",
    lastStep' = StartRun({ t: t }),
    lastDecision' = "none",
  }

  // A run posts to the boundary, as a hook answers `/system`.
  action postEnvelope(t: int): bool = all {
    inRun(t),
    not(waiting),
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    hand1' = hand1,
    hand2' = hand2,
    waiting' = true,
    keepPeeks,
    endRequested' = endRequested,
    attention' = attention,
    requester' = requester,
    driven' = driven,
    lastAction' = "postEnvelope",
    lastStep' = PostEnvelope({ t: t }),
    lastDecision' = "none",
  }

  // `checkBeforeLeave` and `handOverBeforeLeave`: the run reads the
  // attention while it is still in its frame.
  action peek(t: int): bool = all {
    peeksInFrame,
    inRun(t),
    not(peekedOf(t)),
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepBoundary,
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
    inRun(t),
    not(peeksInFrame) or peekedOf(t),
    mode' = mode,
    activeRuns' = activeRuns - 1,
    depth1' = if (t == 1) depth1 - 1 else depth1,
    depth2' = if (t == 2) depth2 - 1 else depth2,
    settle1' = if (t == 1) true else settle1,
    settle2' = if (t == 2) true else settle2,
    keepBoundary,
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

  // A run that left its frame settles. The outermost run of the thread then
  // hands the boundary over; a nested one leaves that to it.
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
      hand1' = if (t == 1) depth1 == 0 else hand1,
      hand2' = if (t == 2) depth2 == 0 else hand2,
      waiting' = waiting,
      peeked1' = if (t == 1 and depth1 > 0) false else peeked1,
      peeked2' = if (t == 2 and depth2 > 0) false else peeked2,
      snap1' = if (t == 1 and depth1 > 0) false else snap1,
      snap2' = if (t == 2 and depth2 > 0) false else snap2,
      endRequested' = endRequested,
      attention' = attention,
      requester' = requester,
      driven' = if (d == "Drive") true else driven,
      lastAction' = "settleAfterRun",
      lastStep' = SettleAfterRun({ t: t }),
      lastDecision' = d,
    }
  }

  // The hand-over's decision: skipped when the attention it read is lowered,
  // else the boundary goes to the pool once the end is asked for.
  def handOverDecision(seen: bool): str =
    if (not(seen)) "Skipped"
    else if (endRequested and waiting) "Handed"
    else "Idle"

  // The outermost run of a thread has settled and hands the boundary over.
  action handOver(t: int): bool = all {
    handOf(t),
    val seen = if (mode == "handOverBeforeLeave") snapOf(t) else attention
    val d = handOverDecision(seen)
    all {
      mode' = mode,
      activeRuns' = activeRuns,
      depth1' = depth1,
      depth2' = depth2,
      settle1' = settle1,
      settle2' = settle2,
      hand1' = if (t == 1) false else hand1,
      hand2' = if (t == 2) false else hand2,
      waiting' = if (d == "Handed") false else waiting,
      peeked1' = if (t == 1) false else peeked1,
      peeked2' = if (t == 2) false else peeked2,
      snap1' = if (t == 1) false else snap1,
      snap2' = if (t == 2) false else snap2,
      endRequested' = endRequested,
      attention' = attention,
      requester' = requester,
      driven' = driven,
      lastAction' = "handOver",
      lastStep' = HandOver({ t: t }),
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
    keepBoundary,
    keepPeeks,
    endRequested' = true,
    attention' = mode != "raiseLate",
    requester' = 1,
    driven' = driven,
    lastAction' = "requestEnd",
    lastStep' = RequestEnd,
    lastDecision' = "none",
  }

  // `raiseLate`: the attention is raised after the request's section.
  action raiseAttention = all {
    mode == "raiseLate",
    endRequested,
    not(attention),
    mode' = mode,
    activeRuns' = activeRuns,
    depth1' = depth1,
    depth2' = depth2,
    settle1' = settle1,
    settle2' = settle2,
    keepBoundary,
    keepPeeks,
    endRequested' = endRequested,
    attention' = true,
    requester' = requester,
    driven' = driven,
    lastAction' = "raiseAttention",
    lastStep' = RaiseAttention,
    lastDecision' = "none",
  }

  // The requester settles once it has asked for the end.
  action requesterSettles = all {
    requester == 1,
    val d = decision(attention)
    all {
      mode' = mode,
      activeRuns' = activeRuns,
      depth1' = depth1,
      depth2' = depth2,
      settle1' = settle1,
      settle2' = settle2,
      keepBoundary,
      keepPeeks,
      endRequested' = endRequested,
      attention' = attention,
      requester' = 2,
      driven' = if (d == "Drive") true else driven,
      lastAction' = "requesterSettles",
      lastStep' = RequesterSettles,
      lastDecision' = d,
    }
  }

  // The requester has settled and hands the boundary over.
  action requesterHandsOver = all {
    requester == 2,
    val d = handOverDecision(attention)
    all {
      mode' = mode,
      activeRuns' = activeRuns,
      depth1' = depth1,
      depth2' = depth2,
      settle1' = settle1,
      settle2' = settle2,
      hand1' = hand1,
      hand2' = hand2,
      waiting' = if (d == "Handed") false else waiting,
      keepPeeks,
      endRequested' = endRequested,
      attention' = attention,
      requester' = 3,
      driven' = driven,
      lastAction' = "requesterHandsOver",
      lastStep' = RequesterHandsOver,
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
    keepBoundary,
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
      postEnvelope(t),
      peek(t),
      leaveRun(t),
      settleAfterRun(t),
      handOver(t),
    },
    requestEnd,
    raiseAttention,
    requesterSettles,
    requesterHandsOver,
    stutter,
  }

  // Whether some context still settles: a run does once it leaves its frame,
  // and the requester once it has asked.
  val settleToCome = depth1 > 0 or depth2 > 0 or settle1 or settle2 or requester == 1

  // Whether some context still hands the boundary over: each does after its
  // settle.
  val handOverToCome = settleToCome or hand1 or hand2 or requester == 2

  // A requested end is never left with nobody to drive it.
  val noStrandedEnd = (endRequested and not(driven)) implies settleToCome

  // Once the end is asked for, no envelope is left at the boundary with
  // nobody to hand it to the pool.
  val noStrandedEnvelope = (endRequested and waiting) implies handOverToCome

  // The count of active runs is the runs in their frames.
  val runsMatchFrames = activeRuns == depth1 + depth2

  // Once the requester has settled, the attention announces the end.
  val requestAnnounced = (endRequested and requester >= 2) implies attention

  val invariant = noStrandedEnd and noStrandedEnvelope and runsMatchFrames and requestAnnounced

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

  // A run that posted to the boundary and read the lowered attention before
  // the request leaves the envelope to the requester.
  run fixedSkippedRunLeavesItsEnvelopeToTheRequesterTest =
    init
      .then(startRun(1))
      .then(postEnvelope(1)).expect(waiting and invariant)
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Skipped" and hand1)
      .then(handOver(1)).expect(lastDecision == "Skipped" and waiting and invariant)
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Drive" and invariant)
      .then(requesterHandsOver).expect(lastDecision == "Handed" and not(waiting) and invariant)

  // A run that posts after the requester is done hands its envelope over
  // itself.
  run fixedRunHandsOverWhatItPostedAfterTheRequestTest =
    init
      .then(startRun(1))
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Idle")
      .then(requesterHandsOver).expect(lastDecision == "Idle" and invariant)
      .then(postEnvelope(1)).expect(waiting and invariant)
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Drive" and waiting and invariant)
      .then(handOver(1)).expect(lastDecision == "Handed" and not(waiting) and invariant)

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
      .then(settleAfterRun(1)).expect(lastDecision == "Skipped" and not(driven) and not(noStrandedEnd))

  // Negative control: a run that decides in its frame whether to hand the
  // boundary over leaves what it posts after the requester is done there,
  // although its settle drives the end.
  run handOverBeforeLeaveStrandsTheEnvelopeTest =
    initHandOverBeforeLeave
      .then(startRun(1))
      .then(peek(1)).expect(not(snap1))
      .then(requestEnd)
      .then(requesterSettles).expect(lastDecision == "Idle")
      .then(requesterHandsOver)
      .then(postEnvelope(1))
      .then(leaveRun(1))
      .then(settleAfterRun(1)).expect(lastDecision == "Drive" and noStrandedEnd and invariant)
      .then(handOver(1)).expect(lastDecision == "Skipped" and noStrandedEnd and not(noStrandedEnvelope))

  // Negative control: an attention raised after the request's section lets
  // the requester's own settle skip, and the end is stranded.
  run raiseLateStrandsTheEndTest =
    initRaiseLate
      .then(requestEnd).expect(endRequested and not(attention))
      .then(requesterSettles).expect(lastDecision == "Skipped")
      .then(raiseAttention).expect(attention and not(driven) and not(noStrandedEnd))
}
