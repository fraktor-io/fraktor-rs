// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of GroupBy and Split (splitWhen / splitAfter):
// maxSubstreams accounting (GroupBy only), allowClosedSubstreamRecreation, per-substream
// firstPush & backpressure nextElement ownership, Split normal rollover, supervision
// (Stop / Resume), eager substream cancel, parent input pull state (re-entry guard),
// and Rust 3-perspective abnormal transitions
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:385-775
//   - stream/src/main/scala/org/apache/pekko/stream/TooManySubstreamsOpenException.scala:14-24
module substream_groupby_split {
  pure val MAX_SUBSTREAMS = 2

  // Substream slot state: 0 = Closed, 1 = OpenFirstPushPending, 2 = OpenActive
  pure val SUB_CLOSED = 0
  pure val SUB_FIRST_PENDING = 1
  pure val SUB_ACTIVE = 2

  // Pure domain decision: GroupBy budget validation & capacity check
  // StreamOfStreams.scala:391, 481-486
  pure def isValidMaxSubstreams(maxSub: int): bool = maxSub >= 1

  pure def canOpenSubstream(active: int, closed: int, maxSub: int): bool =
    (active + closed) < maxSub

  pure def nextClosedAfterSubstreamClose(closed: int, allowRecreation: bool): int =
    if (allowRecreation) closed else (closed + 1)

  pure def slotActiveCount(s0: int, s1: int): int =
    (if (s0 != SUB_CLOSED) 1 else 0) + (if (s1 != SUB_CLOSED) 1 else 0)

  pure def slotFirstPushCount(s0: int, s1: int): int =
    (if (s0 == SUB_FIRST_PENDING) 1 else 0) + (if (s1 == SUB_FIRST_PENDING) 1 else 0)

  // Mode: 0 = GroupBy, 1 = SplitWhen (SplitBefore), 2 = SplitAfter
  var opMode: int
  var allowRecreation: bool
  var eagerCancel: bool

  // Two explicit substream slots so ownership of firstPush and nextElement is exact
  var sub0: int
  var sub1: int
  var closedSubstreams: int
  // Perspective 1: owner of backpressured nextElement (-1 = none, 0 = sub0, 1 = sub1)
  var nextElemOwner: int
  var keepGoing: bool
  // Track Split rollover count (independent of GroupBy's maxSubstreams budget)
  var splitRolloverCount: int

  // Perspective 3: real parent input pull demand state & overlap counter
  var parentInPulled: bool
  var parentPullOverlapCount: int

  var upstreamClosed: bool
  var downstreamClosed: bool
  var stageCompleted: bool
  var stageFailed: bool

  // Counter for budget overshoot (used only to model GroupBy overshoot negative control)
  var groupByOpenedOverBudget: bool

  action init: bool = all {
    opMode' = 0,
    allowRecreation' = false,
    eagerCancel' = false,
    sub0' = SUB_CLOSED,
    sub1' = SUB_CLOSED,
    closedSubstreams' = 0,
    nextElemOwner' = -1,
    keepGoing' = false,
    splitRolloverCount' = 0,
    parentInPulled' = false,
    parentPullOverlapCount' = 0,
    upstreamClosed' = false,
    downstreamClosed' = false,
    stageCompleted' = false,
    stageFailed' = false,
    groupByOpenedOverBudget' = false,
  }

  // Configure SplitWhen (SplitBefore) with eagerCancel = true
  action configureSplitEagerCancel: bool = all {
    opMode == 0,
    slotActiveCount(sub0, sub1) == 0,
    closedSubstreams == 0,
    not(stageCompleted),
    not(stageFailed),
    opMode' = 1,
    allowRecreation' = false,
    eagerCancel' = true,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // Configure SplitAfter (normal split rollover, eagerCancel = false)
  action configureSplitAfter: bool = all {
    opMode == 0,
    slotActiveCount(sub0, sub1) == 0,
    closedSubstreams == 0,
    not(stageCompleted),
    not(stageFailed),
    opMode' = 2,
    allowRecreation' = false,
    eagerCancel' = false,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  action enableRecreationMode: bool = all {
    opMode == 0,
    slotActiveCount(sub0, sub1) == 0,
    closedSubstreams == 0,
    not(allowRecreation),
    not(stageCompleted),
    not(stageFailed),
    opMode' = opMode,
    allowRecreation' = true,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // StreamOfStreams.scala:484-509, 642-675 — open substream
  // Cumulative active + closed < MAX_SUBSTREAMS applies to GroupBy (opMode == 0);
  // Split (opMode == 1 or 2) has at most 1 active substream at a time.
  action openSubstream: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(downstreamClosed),
    (sub0 == SUB_CLOSED or (opMode == 0 and sub1 == SUB_CLOSED)),
    ((opMode != 0) or canOpenSubstream(slotActiveCount(sub0, sub1), closedSubstreams, MAX_SUBSTREAMS)),
    val useSlot0 = (sub0 == SUB_CLOSED)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = if (useSlot0) SUB_FIRST_PENDING else sub0,
      sub1' = if (useSlot0) sub1 else SUB_FIRST_PENDING,
      closedSubstreams' = closedSubstreams,
      nextElemOwner' = nextElemOwner,
      keepGoing' = true,
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = false,
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = upstreamClosed,
      downstreamClosed' = downstreamClosed,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // StreamOfStreams.scala:642-675, 729-755 — Split normal rollover: closes current substream
  // only after its first element and any held element have been delivered, then opens next substream
  // without consuming GroupBy's cumulative closedSubstreams budget
  action splitRolloverToNextSubstream: bool = all {
    (opMode == 1 or opMode == 2),
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(downstreamClosed),
    sub0 == SUB_ACTIVE,
    nextElemOwner == -1,
    splitRolloverCount < 4,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = SUB_FIRST_PENDING,
    sub1' = SUB_CLOSED,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = -1,
    keepGoing' = true,
    splitRolloverCount' = splitRolloverCount + 1,
    parentInPulled' = false,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // StreamOfStreams.scala:484-493 — exceeding maxSubstreams fails under Stop decider
  action rejectOverMaxSubstreamsStop: bool = all {
    opMode == 0,
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    not(canOpenSubstream(slotActiveCount(sub0, sub1), closedSubstreams, MAX_SUBSTREAMS)),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = SUB_CLOSED,
    sub1' = SUB_CLOSED,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = -1,
    keepGoing' = false,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = false,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // StreamOfStreams.scala:484-493 — Resume skips element and issues pull(in) only if !hasBeenPulled(in)
  action resumeSkipOnError: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    nextElemOwner == -1,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = true,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // Perspective 1: active substream backpressures -> parent holds nextElement owned by that substream
  action holdNextElementBackpressure: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    nextElemOwner == -1,
    (sub0 == SUB_ACTIVE or sub1 == SUB_ACTIVE),
    val targetOwner = if (sub0 == SUB_ACTIVE) 0 else 1
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = sub0,
      sub1' = sub1,
      closedSubstreams' = closedSubstreams,
      nextElemOwner' = targetOwner,
      keepGoing' = keepGoing,
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = false,
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = upstreamClosed,
      downstreamClosed' = downstreamClosed,
      stageCompleted' = stageCompleted,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // StreamOfStreams.scala:544-558 — substream onPull delivers its own firstPush or held nextElement,
  // or pulls parent input only if !parentInPulled (Perspective 1 & 3)
  action substreamPullDeliversPending: bool = all {
    not(stageCompleted),
    not(stageFailed),
    (sub0 != SUB_CLOSED or sub1 != SUB_CLOSED),
    val pullSlot =
      if (sub0 == SUB_FIRST_PENDING) 0
      else if (sub1 == SUB_FIRST_PENDING) 1
      else if (nextElemOwner == 0 and sub0 == SUB_ACTIVE) 0
      else if (nextElemOwner == 1 and sub1 == SUB_ACTIVE) 1
      else if (sub0 == SUB_ACTIVE) 0
      else 1
    val nextS0 = if (pullSlot == 0 and sub0 == SUB_FIRST_PENDING) SUB_ACTIVE else sub0
    val nextS1 = if (pullSlot == 1 and sub1 == SUB_FIRST_PENDING) SUB_ACTIVE else sub1
    val consumedFirst = (pullSlot == 0 and sub0 == SUB_FIRST_PENDING) or (pullSlot == 1 and sub1 == SUB_FIRST_PENDING)
    val consumedHeld = (not(consumedFirst) and nextElemOwner == pullSlot)
    val nextOwner = if (consumedHeld) -1 else nextElemOwner
    val shouldPullParent = not(consumedFirst) and not(consumedHeld) and not(upstreamClosed) and not(parentInPulled)
    val shouldComplete = upstreamClosed and (slotFirstPushCount(nextS0, nextS1) == 0) and (nextOwner == -1)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = if (shouldComplete) SUB_CLOSED else nextS0,
      sub1' = if (shouldComplete) SUB_CLOSED else nextS1,
      closedSubstreams' = closedSubstreams,
      nextElemOwner' = nextOwner,
      keepGoing' = if (shouldComplete) false else (slotFirstPushCount(nextS0, nextS1) > 0 or upstreamClosed or downstreamClosed),
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = if (shouldComplete) false else (parentInPulled or shouldPullParent),
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = upstreamClosed,
      downstreamClosed' = if (shouldComplete) true else downstreamClosed,
      stageCompleted' = shouldComplete,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // StreamOfStreams.scala:511-520, 560-566, 719-728 — substream cancel or subscription timeout
  // Only clears nextElemOwner if the cancelled substream owned it, and only removes that substream's firstPush.
  action substreamCancelOrTimeout: bool = all {
    not(stageCompleted),
    not(stageFailed),
    (sub0 != SUB_CLOSED or sub1 != SUB_CLOSED),
    // Prefer cancelling sub1 when both are open so B-cancel while A holds nextElement is reachable
    val cancelSlot = if (sub1 != SUB_CLOSED) 1 else 0
    val nextS0 = if (cancelSlot == 0) SUB_CLOSED else sub0
    val nextS1 = if (cancelSlot == 1) SUB_CLOSED else sub1
    val nextActive = slotActiveCount(nextS0, nextS1)
    val nextClosed =
      if (opMode == 0) nextClosedAfterSubstreamClose(closedSubstreams, allowRecreation)
      else closedSubstreams
    val nextOwner = if (nextElemOwner == cancelSlot) -1 else nextElemOwner
    val finishStage = eagerCancel or ((downstreamClosed or upstreamClosed) and nextActive == 0)
    val shouldPullParent =
      (opMode == 0) and not(finishStage) and not(upstreamClosed) and (nextOwner == -1) and not(parentInPulled)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = if (finishStage) SUB_CLOSED else nextS0,
      sub1' = if (finishStage) SUB_CLOSED else nextS1,
      closedSubstreams' = nextClosed,
      nextElemOwner' = if (finishStage) -1 else nextOwner,
      keepGoing' = if (finishStage) false else keepGoing,
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = if (finishStage) false else (parentInPulled or shouldPullParent),
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = if (finishStage) true else upstreamClosed,
      downstreamClosed' = if (finishStage) true else downstreamClosed,
      stageCompleted' = finishStage,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // StreamOfStreams.scala:464 — upstream finish: defer completion if any firstPushPending or held nextElement
  action onUpstreamFinish: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(upstreamClosed),
    val canCompleteNow = (slotFirstPushCount(sub0, sub1) == 0) and (nextElemOwner == -1)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = if (canCompleteNow) SUB_CLOSED else sub0,
      sub1' = if (canCompleteNow) SUB_CLOSED else sub1,
      closedSubstreams' = closedSubstreams,
      nextElemOwner' = nextElemOwner,
      keepGoing' = not(canCompleteNow),
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = false,
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = true,
      downstreamClosed' = if (canCompleteNow) true else downstreamClosed,
      stageCompleted' = canCompleteNow,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // StreamOfStreams.scala:466, 637-640 — master downstream cancel: keepGoing while active substreams remain
  action onMasterDownstreamCancel: bool = all {
    not(stageCompleted),
    not(stageFailed),
    not(downstreamClosed),
    val canCancelNow = (slotActiveCount(sub0, sub1) == 0)
    all {
      opMode' = opMode,
      allowRecreation' = allowRecreation,
      eagerCancel' = eagerCancel,
      sub0' = sub0,
      sub1' = sub1,
      closedSubstreams' = closedSubstreams,
      nextElemOwner' = nextElemOwner,
      keepGoing' = not(canCancelNow),
      splitRolloverCount' = splitRolloverCount,
      parentInPulled' = if (canCancelNow) false else parentInPulled,
      parentPullOverlapCount' = parentPullOverlapCount,
      upstreamClosed' = if (canCancelNow) true else upstreamClosed,
      downstreamClosed' = true,
      stageCompleted' = canCancelNow,
      stageFailed' = stageFailed,
      groupByOpenedOverBudget' = groupByOpenedOverBudget,
    }
  }

  // Perspective 2: upstream failure aborts master and all active substreams cleanly
  action onUpstreamFailureAbort: bool = all {
    not(stageCompleted),
    not(stageFailed),
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = SUB_CLOSED,
    sub1' = SUB_CLOSED,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = -1,
    keepGoing' = false,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = false,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  action idle: bool = all {
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  action step: bool = any {
    configureSplitEagerCancel,
    configureSplitAfter,
    enableRecreationMode,
    openSubstream,
    splitRolloverToNextSubstream,
    rejectOverMaxSubstreamsStop,
    resumeSkipOnError,
    holdNextElementBackpressure,
    substreamPullDeliversPending,
    substreamCancelOrTimeout,
    onUpstreamFinish,
    onMasterDownstreamCancel,
    onUpstreamFailureAbort,
    idle,
  }

  // --- Invariants (all derived from real state/counters) ---
  val budgetNeverExceeded =
    not(groupByOpenedOverBudget) and
    ((opMode == 0) implies ((slotActiveCount(sub0, sub1) + closedSubstreams) <= MAX_SUBSTREAMS))

  val firstPushKeptAliveBeforeComplete =
    stageCompleted implies (slotFirstPushCount(sub0, sub1) == 0 and nextElemOwner == -1 and slotActiveCount(sub0, sub1) == 0)

  val heldElemOwnerIsActive =
    (nextElemOwner == 0 implies sub0 == SUB_ACTIVE) and
    (nextElemOwner == 1 implies sub1 == SUB_ACTIVE)

  val abortDrainsAllSubstreams =
    stageFailed implies (slotActiveCount(sub0, sub1) == 0 and slotFirstPushCount(sub0, sub1) == 0 and nextElemOwner == -1)

  val noReentrantDoublePull =
    parentPullOverlapCount == 0

  val invariant = and {
    budgetNeverExceeded,
    firstPushKeptAliveBeforeComplete,
    heldElemOwnerIsActive,
    abortDrainsAllSubstreams,
    noReentrantDoublePull,
  }

  // --- Negative-control bug actions ---
  // Bug 1: open substream ignoring GroupBy maxSubstreams limit
  action bugExceedMaxSubstreams: bool = all {
    opMode == 0,
    (slotActiveCount(sub0, sub1) + closedSubstreams) == MAX_SUBSTREAMS,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams + 1,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = true,
  }

  // Bug 2 (Perspective 1): complete stage on upstream finish while firstPushPending > 0
  action bugCompleteDroppingFirstPush: bool = all {
    slotFirstPushCount(sub0, sub1) > 0,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = false,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = true,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = true,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // Bug 3 (Perspective 2 - Drop leak): fail stage without closing active substreams
  action bugAbortLeaksActiveSubstream: bool = all {
    slotActiveCount(sub0, sub1) > 0,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = false,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = parentInPulled,
    parentPullOverlapCount' = parentPullOverlapCount,
    upstreamClosed' = true,
    downstreamClosed' = true,
    stageCompleted' = false,
    stageFailed' = true,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  // Bug 4 (Perspective 3 - Re-entry): substream callback issues second pull(in) while parentInPulled == true
  action bugReentrantDoublePull: bool = all {
    slotActiveCount(sub0, sub1) > 0,
    parentInPulled,
    opMode' = opMode,
    allowRecreation' = allowRecreation,
    eagerCancel' = eagerCancel,
    sub0' = sub0,
    sub1' = sub1,
    closedSubstreams' = closedSubstreams,
    nextElemOwner' = nextElemOwner,
    keepGoing' = keepGoing,
    splitRolloverCount' = splitRolloverCount,
    parentInPulled' = true,
    parentPullOverlapCount' = parentPullOverlapCount + 1,
    upstreamClosed' = upstreamClosed,
    downstreamClosed' = downstreamClosed,
    stageCompleted' = stageCompleted,
    stageFailed' = stageFailed,
    groupByOpenedOverBudget' = groupByOpenedOverBudget,
  }

  action mutantStep: bool = any { step, bugExceedMaxSubstreams }

  // --- Positive witness runs ---
  // Exercises A firstPush -> B open (firstPush pending) -> A holds nextElement -> B cancels (A's held element preserved!) -> A delivers & completes
  run groupByBudgetAndBackpressureTest =
    init
      .then(openSubstream)
      .then(substreamPullDeliversPending)
      .then(resumeSkipOnError)
      .then(openSubstream)
      .then(holdNextElementBackpressure)
      .then(substreamCancelOrTimeout)
      .expect(and {
        invariant,
        sub0 == SUB_ACTIVE,
        sub1 == SUB_CLOSED,
        slotFirstPushCount(sub0, sub1) == 0,
        nextElemOwner == 0,
      })
      .then(onUpstreamFinish)
      .then(substreamPullDeliversPending)
      .expect(and {
        invariant,
        isValidMaxSubstreams(2),
        not(isValidMaxSubstreams(0)),
        not(canOpenSubstream(2, 0, 2)),
        stageCompleted,
        slotActiveCount(sub0, sub1) == 0,
      })

  run groupByRecreationAndMasterCancelTest =
    init
      .then(enableRecreationMode)
      .then(openSubstream)
      .then(substreamCancelOrTimeout)
      .then(openSubstream)
      .then(onMasterDownstreamCancel)
      .then(substreamCancelOrTimeout)
      .expect(and {
        invariant,
        nextClosedAfterSubstreamClose(0, true) == 0,
        nextClosedAfterSubstreamClose(0, false) == 1,
        closedSubstreams == 0,
        stageCompleted,
      })

  run splitAfterRolloverBeyondMaxTest =
    init
      .then(configureSplitAfter)
      .then(openSubstream)
      .then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream)
      .then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream)
      .then(substreamPullDeliversPending)
      .then(splitRolloverToNextSubstream)
      .then(substreamPullDeliversPending)
      .then(onUpstreamFinish)
      .expect(and {
        invariant,
        splitRolloverCount == 3,
        closedSubstreams == 0,
        stageCompleted,
      })

  run splitEagerCancelAndAbortTest =
    init
      .then(configureSplitEagerCancel)
      .then(openSubstream)
      .then(substreamCancelOrTimeout)
      .expect(and {
        invariant,
        stageCompleted,
        slotActiveCount(sub0, sub1) == 0,
      })

  run groupByOverMaxFailsTest =
    init
      .then(openSubstream)
      .then(openSubstream)
      .then(rejectOverMaxSubstreamsStop)
      .expect(and {
        invariant,
        stageFailed,
        slotActiveCount(sub0, sub1) == 0,
      })

  run upstreamFailureAbortsSubstreamsTest =
    init
      .then(openSubstream)
      .then(onUpstreamFailureAbort)
      .expect(and {
        invariant,
        stageFailed,
        slotActiveCount(sub0, sub1) == 0,
      })

  // --- Negative-control runs ---
  run bugExceedMaxSubstreamsTest =
    init
      .then(openSubstream)
      .then(openSubstream)
      .then(bugExceedMaxSubstreams)
      .expect(not(budgetNeverExceeded) and not(invariant))

  run bugCompleteDroppingFirstPushTest =
    init
      .then(openSubstream)
      .then(bugCompleteDroppingFirstPush)
      .expect(not(firstPushKeptAliveBeforeComplete) and not(invariant))

  run bugAbortLeaksActiveSubstreamTest =
    init
      .then(openSubstream)
      .then(bugAbortLeaksActiveSubstream)
      .expect(not(abortDrainsAllSubstreams) and not(invariant))

  run bugReentrantDoublePullTest =
    init
      .then(openSubstream)
      .then(substreamPullDeliversPending)
      .then(substreamPullDeliversPending)
      .then(bugReentrantDoublePull)
      .expect(not(noReentrantDoublePull) and not(invariant))
}
