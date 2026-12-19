// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of synchronized alignment stages: Zip / ZipWith /
// ZipN / ZipWithN, ZipAll, ZipLatest / ZipLatestWith, ZipWithIndex, and Unzip / UnzipWith
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1086-1362
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3222-3395
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:24-67
//   - stream/src/main/boilerplate/org/apache/pekko/stream/scaladsl/UnzipWithApply.scala.template:60-103
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipSpec.scala:86-107
module zip_unzip_alignment {
  // opKind fixed at init: 0 = Zip/ZipWith/ZipN, 1 = ZipAll, 2 = ZipLatest, 3 = Unzip
  var opKind: int
  var eagerComplete: bool

  // 2 input ports (for Zip*) and 2 output ports (for Unzip)
  var in0Avail: bool
  var in1Avail: bool
  var in0Closed: bool
  var in1Closed: bool
  var in0Seen: bool
  var in1Seen: bool

  var out0Pulled: bool
  var out1Pulled: bool
  var out0Closed: bool
  var out1Closed: bool
  var upPulled: bool

  // stageState: 0 = Running, 1 = Completed, 2 = Cancelled
  var stageState: int
  var emitCount: int

  // Monitoring flags
  var zipEmittedIncomplete: bool
  var unzipPulledEarly: bool
  var zipAllCompletedWithoutDemand: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2, 3))
    nondet ec = oneOf(Set(false, true))
    all {
      opKind' = k,
      eagerComplete' = ec,
      in0Avail' = false,
      in1Avail' = false,
      in0Closed' = false,
      in1Closed' = false,
      in0Seen' = false,
      in1Seen' = false,
      out0Pulled' = false,
      out1Pulled' = false,
      out0Closed' = false,
      out1Closed' = false,
      upPulled' = false,
      stageState' = 0,
      emitCount' = 0,
      zipEmittedIncomplete' = false,
      unzipPulledEarly' = false,
      zipAllCompletedWithoutDemand' = false,
    }
  }

  // Input 0 arrives (Zip / ZipAll / ZipLatest)
  action zipPush0: bool = all {
    opKind != 3,
    stageState == 0,
    not(in0Closed),
    not(in0Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = not(zipAllPushEmits(in1Avail, in1Closed)),
    in1Avail' = (in1Avail and not(zipAllPushEmits(in1Avail, in1Closed))),
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = true,
    in1Seen' = in1Seen,
    out0Pulled' = (out0Pulled and not(zipAllPushEmits(in1Avail, in1Closed))),
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = if (zipAllPushEmits(in1Avail, in1Closed)) emitCount + 1 else emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Input 1 arrives (Zip / ZipAll / ZipLatest)
  action zipPush1: bool = all {
    opKind != 3,
    stageState == 0,
    not(in1Closed),
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = (in0Avail and not(zipAllPushEmits(in0Avail, in0Closed))),
    in1Avail' = not(zipAllPushEmits(in0Avail, in0Closed)),
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = true,
    out0Pulled' = (out0Pulled and not(zipAllPushEmits(in0Avail, in0Closed))),
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = if (zipAllPushEmits(in0Avail, in0Closed)) emitCount + 1 else emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Graph.scala:1293-1362, Flow.scala:3235-3260 — Zip and ZipAll emit normal pair when both available.
  action zipEmitPair: bool = all {
    opKind == 0 or opKind == 1,
    stageState == 0,
    not(out0Pulled),
    in0Avail,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (opKind == 0 and (in0Closed or in1Closed)) 1
                  else 0,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Graph.scala:1293-1362 — Zip upstream 0 closes; completes if in0 has no buffered element.
  action zipUpstream0Finish: bool = all {
    opKind == 0,
    stageState == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = true,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (not(in0Avail)) 1 else 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Flow.scala:3239-3260 — ZipAll: side 0 closes. A pending downstream pull pads the other side's
  // element, or completes the stage once both sides are closed and drained; without one it never completes.
  action zipAllClose0: bool = all {
    opKind == 1,
    stageState == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = (in1Avail and not(out0Pulled and not(in0Avail))),
    in0Closed' = true,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = (out0Pulled and (in0Avail or not(in1Avail or in1Closed))),
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (out0Pulled and in1Closed and not(in0Avail) and not(in1Avail)) 1 else 0,
    emitCount' = if (out0Pulled and not(in0Avail) and in1Avail) emitCount + 1 else emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Flow.scala:3239-3260 — ZipAll: side 1 closes; mirror of zipAllClose0.
  action zipAllClose1: bool = all {
    opKind == 1,
    stageState == 0,
    not(in1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = (in0Avail and not(out0Pulled and not(in1Avail))),
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = true,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = (out0Pulled and (in1Avail or not(in0Avail or in0Closed))),
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (out0Pulled and in0Closed and not(in0Avail) and not(in1Avail)) 1 else 0,
    emitCount' = if (out0Pulled and not(in1Avail) and in0Avail) emitCount + 1 else emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Flow.scala:3239-3260 — ZipAll padded emit when one side is closed & drained and other has an element.
  // Completion always needs a further downstream pull (zipAllPull), because the terminal
  // (passedEnd, passedEnd) pair only reaches takeWhile on demand.
  action zipAllEmitPadded: bool = all {
    opKind == 1,
    stageState == 0,
    not(out0Pulled),
    (in0Closed and not(in0Avail) and in1Avail) or (in1Closed and not(in1Avail) and in0Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = 0,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // Flow.scala:3239-3260 — ZipAll with a pending downstream pull emits as soon as an arriving element
  // meets an element or a closed and drained side on the other input.
  def zipAllPushEmits(otherAvail: bool, otherClosed: bool): bool =
    opKind == 1 and out0Pulled and (otherAvail or otherClosed)

  // Flow.scala:3239-3260, ActorGraphInterpreter.scala:543 — ZipAll downstream pull with nothing to emit.
  // It completes the stage iff both sides are closed and drained; otherwise the pull stays pending.
  action zipAllPull: bool = all {
    opKind == 1,
    stageState == 0,
    not(out0Pulled),
    not(in0Avail and in1Avail),
    not((in0Closed and not(in0Avail) and in1Avail) or (in1Closed and not(in1Avail) and in0Avail)),
    val drainedBoth = in0Closed and in1Closed and not(in0Avail) and not(in1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Closed' = in0Closed,
      in1Closed' = in1Closed,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      out0Pulled' = not(drainedBoth),
      out1Pulled' = out1Pulled,
      out0Closed' = out0Closed,
      out1Closed' = out1Closed,
      upPulled' = upPulled,
      stageState' = if (drainedBoth) 1 else 0,
      emitCount' = emitCount,
      zipEmittedIncomplete' = zipEmittedIncomplete,
      unzipPulledEarly' = unzipPulledEarly,
      zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
    }
  }

  // Graph.scala:1111-1163 — ZipLatest emits only once both inputs have been seen, and completes if deferred close pending.
  action zipLatestEmit: bool = all {
    opKind == 2,
    stageState == 0,
    in0Seen,
    in1Seen,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if ((in0Closed and in1Closed) or (eagerComplete and (in0Closed or in1Closed))) 1 else 0,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // GraphZipLatestWithSpec:121-184, ZipLatestWithApply.scala.template:113-130 —
  // ZipLatest input 0 closes; completes immediately if in0 never emitted, otherwise defers while unemitted value exists.
  action zipLatestClose0: bool = all {
    opKind == 2,
    stageState == 0,
    not(in0Closed),
    val hasUnemitted = in0Avail or in1Avail
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Closed' = true,
      in1Closed' = in1Closed,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      out0Pulled' = out0Pulled,
      out1Pulled' = out1Pulled,
      out0Closed' = out0Closed,
      out1Closed' = out1Closed,
      upPulled' = upPulled,
      stageState' = if (not(in0Seen) or (not(hasUnemitted) and (eagerComplete or in1Closed))) 1 else 0,
      emitCount' = emitCount,
      zipEmittedIncomplete' = zipEmittedIncomplete,
      unzipPulledEarly' = unzipPulledEarly,
      zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
    }
  }

  action zipLatestClose1: bool = all {
    opKind == 2,
    stageState == 0,
    not(in1Closed),
    val hasUnemitted = in0Avail or in1Avail
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      in0Avail' = in0Avail,
      in1Avail' = in1Avail,
      in0Closed' = in0Closed,
      in1Closed' = true,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      out0Pulled' = out0Pulled,
      out1Pulled' = out1Pulled,
      out0Closed' = out0Closed,
      out1Closed' = out1Closed,
      upPulled' = upPulled,
      stageState' = if (not(in1Seen) or (not(hasUnemitted) and (eagerComplete or in0Closed))) 1 else 0,
      emitCount' = emitCount,
      zipEmittedIncomplete' = zipEmittedIncomplete,
      unzipPulledEarly' = unzipPulledEarly,
      zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
    }
  }

  // UnzipWithApply.scala.template:76-82 — Unzip pulls upstream only when all open outputs have pulled.
  action unzipPull0: bool = all {
    opKind == 3,
    stageState == 0,
    not(out0Closed),
    not(out0Pulled),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = true,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = if (out1Pulled or out1Closed) true else upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action unzipPull1: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Closed),
    not(out1Pulled),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = true,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = if (out0Pulled or out0Closed) true else upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // UnzipWithApply.scala.template:84-90, GraphUnzipSpec:86-107 —
  // Unzip cancels stage ONLY when all downstreams have cancelled; single downstream cancel keeps other open.
  action unzipCancel1: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = false,
    out0Closed' = out0Closed,
    out1Closed' = true,
    upPulled' = if (out0Closed) false else if (out0Pulled) true else upPulled,
    stageState' = if (out0Closed) 2 else 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action unzipCancel0: bool = all {
    opKind == 3,
    stageState == 0,
    not(out0Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = false,
    out1Pulled' = out1Pulled,
    out0Closed' = true,
    out1Closed' = out1Closed,
    upPulled' = if (out1Closed) false else if (out1Pulled) true else upPulled,
    stageState' = if (out1Closed) 2 else 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action step: bool = any {
    zipPush0,
    zipPush1,
    zipEmitPair,
    zipUpstream0Finish,
    zipAllClose0,
    zipAllClose1,
    zipAllEmitPadded,
    zipAllPull,
    zipLatestEmit,
    zipLatestClose0,
    zipLatestClose1,
    unzipPull0,
    unzipPull1,
    unzipCancel0,
    unzipCancel1,
    idle,
  }

  // --- Invariants ---

  val zipNeverEmitsWithoutAllInputs = not(zipEmittedIncomplete)

  val zipAllCompletesOnlyWhenBothClosed =
    (opKind == 1 and stageState == 1) implies (in0Closed and in1Closed)

  // Flow.scala:3239-3260 — ZipAll completes only while a downstream pull is pending (#1054).
  val zipAllCompletesOnlyOnDemand = not(zipAllCompletedWithoutDemand)

  val zipLatestWaitsInitialAllInputs =
    (opKind == 2 and emitCount > 0) implies (in0Seen and in1Seen)

  // Unzip pulls upstream only when all OPEN outputs have pulled, and cancels stage only when ALL outputs closed.
  val unzipRequiresAllOutputsPulled =
    not(unzipPulledEarly) and
    ((opKind == 3 and stageState == 0 and upPulled) implies
      ((out0Pulled or out0Closed) and (out1Pulled or out1Closed))) and
    ((opKind == 3 and out0Closed and out1Closed) implies stageState == 2)

  val invariant = and {
    zipNeverEmitsWithoutAllInputs,
    zipAllCompletesOnlyWhenBothClosed,
    zipAllCompletesOnlyOnDemand,
    zipLatestWaitsInitialAllInputs,
    unzipRequiresAllOutputsPulled,
  }

  // --- Broken actions for negative-control verification ---

  action bugZipEmitsSingleInput: bool = all {
    opKind == 0,
    stageState == 0,
    in0Avail,
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = true,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action bugZipAllCompletesOnFirstClose: bool = all {
    opKind == 1,
    stageState == 0,
    not(in0Closed),
    not(in1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = true,
    in1Closed' = false,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = 1,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  // #1054 defect: the last side closes with both sides drained and no downstream pull, and the stage completes.
  action bugZipAllCompletesWithoutDemand: bool = all {
    opKind == 1,
    stageState == 0,
    not(out0Pulled),
    in0Closed,
    not(in1Closed),
    not(in0Avail),
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = true,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = 1,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = true,
  }

  action bugZipLatestEmitsBeforeBothReady: bool = all {
    opKind == 2,
    stageState == 0,
    in0Seen,
    not(in1Seen),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action bugUnzipPullsWithOneMissing: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Pulled),
    not(out1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = true,
    out1Pulled' = false,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = true,
    stageState' = 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = true,
    zipAllCompletedWithoutDemand' = zipAllCompletedWithoutDemand,
  }

  action mutantStep: bool = any { step, bugZipEmitsSingleInput }

  action initOp(k: int, ec: bool): bool = all {
    opKind' = k, eagerComplete' = ec,
    in0Avail' = false, in1Avail' = false, in0Closed' = false, in1Closed' = false,
    in0Seen' = false, in1Seen' = false,
    out0Pulled' = false, out1Pulled' = false, out0Closed' = false, out1Closed' = false,
    upPulled' = false, stageState' = 0, emitCount' = 0,
    zipEmittedIncomplete' = false, unzipPulledEarly' = false, zipAllCompletedWithoutDemand' = false,
  }

  // --- Positive witness runs ---

  run zipSyncPairAndCompleteTest =
    initOp(0, false)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipEmitPair)
      .then(zipUpstream0Finish)
      .expect(invariant and emitCount == 1 and stageState == 1)

  run zipAllNormalPairThenPadAndCompleteTest =
    initOp(1, false)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipEmitPair)
      .then(zipAllClose0)
      .then(zipPush1)
      .then(zipAllEmitPadded)
      .then(zipAllClose1)
      .expect(invariant and stageState == 0 and emitCount == 2)
      .then(zipAllPull)
      .expect(invariant and stageState == 1 and emitCount == 2)

  // #1054: both sides drain while no downstream pull is pending; only the next pull completes.
  run zipAllDrainedWaitsForDemandTest =
    initOp(1, false)
      .then(zipAllClose0)
      .then(zipAllClose1)
      .expect(invariant and stageState == 0 and emitCount == 0)
      .then(zipAllPull)
      .expect(invariant and stageState == 1 and emitCount == 0)

  // A pending pull emits on arrival, pads on arrival after the other side drained, and completes on the last close.
  run zipAllPendingPullEmitsAndCompletesTest =
    initOp(1, false)
      .then(zipAllPull)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipAllPull)
      .then(zipAllClose0)
      .then(zipPush1)
      .then(zipAllPull)
      .then(zipAllClose1)
      .expect(invariant and stageState == 1 and emitCount == 2)

  run zipLatestNonEagerAndEagerCloseTest =
    initOp(2, false)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipLatestEmit)
      .then(zipLatestClose0)
      .then(zipPush1)
      .then(zipLatestEmit)
      .then(zipLatestClose1)
      .expect(invariant and stageState == 1 and emitCount == 2)

  run unzipContinuesAfterOneCancelAndCancelsOnBothTest =
    initOp(3, false)
      .then(unzipCancel1)
      .then(unzipPull0)
      .then(unzipCancel0)
      .then(idle)
      .expect(invariant and stageState == 2)

  run unzipBothOutputsPullSyncTest =
    initOp(3, false)
      .then(unzipPull0)
      .then(unzipPull1)
      .expect(invariant and upPulled and stageState == 0)

  // --- Negative-control runs ---

  run bugZipEmitsSingleInputTest =
    initOp(0, false)
      .then(zipPush0)
      .then(bugZipEmitsSingleInput)
      .expect(not(zipNeverEmitsWithoutAllInputs) and not(invariant))

  run bugZipAllCompletesOnFirstCloseTest =
    initOp(1, false)
      .then(bugZipAllCompletesOnFirstClose)
      .expect(not(zipAllCompletesOnlyWhenBothClosed) and not(invariant))

  run bugZipAllCompletesWithoutDemandTest =
    initOp(1, false)
      .then(zipAllClose0)
      .then(bugZipAllCompletesWithoutDemand)
      .expect(not(zipAllCompletesOnlyOnDemand) and not(invariant))

  run bugZipLatestEmitsBeforeBothReadyTest =
    initOp(2, false)
      .then(zipPush0)
      .then(bugZipLatestEmitsBeforeBothReady)
      .expect(not(zipLatestWaitsInitialAllInputs) and not(invariant))

  run bugUnzipPullsWithOneMissingTest =
    initOp(3, false)
      .then(bugUnzipPullsWithOneMissing)
      .expect(not(unzipRequiresAllOutputsPulled) and not(invariant))
}
