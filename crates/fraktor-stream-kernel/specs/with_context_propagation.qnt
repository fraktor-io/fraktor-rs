// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of SourceWithContext / FlowWithContext / FlowWithContextOps
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/SourceWithContext.scala:109-200
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContext.scala:121-193
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/FlowWithContextOps.scala:1-511
module with_context_propagation {
  // Element-context correspondence counters (bounded)
  var pairCount: int
  var ctxSwapped: bool
  var mapConcatExpanded: int
  var mapConcatOriginCtxKept: bool
  var groupedElemLen: int
  var groupedCtxLen: int
  var alsoToElemCount: int
  var alsoToCtxCount: int
  var alsoToLeakedCtx: bool
  var unsafeViaPaired: bool

  action init: bool = all {
    pairCount' = 0,
    ctxSwapped' = false,
    mapConcatExpanded' = 0,
    mapConcatOriginCtxKept' = true,
    groupedElemLen' = 0,
    groupedCtxLen' = 0,
    alsoToElemCount' = 0,
    alsoToCtxCount' = 0,
    alsoToLeakedCtx' = false,
    unsafeViaPaired' = true,
  }

  // SourceWithContext.scala:109, FlowWithContextOps.scala — map/filter preserves ctx
  action mapOrFilterPreserveCtx: bool = all {
    pairCount < 3,
    pairCount' = pairCount + 1,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  // FlowWithContextOps.scala:120-165 — mapConcat duplicates origin ctx across expanded elements
  action mapConcatDuplicateCtx: bool = all {
    mapConcatExpanded < 2,
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded + 1,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  // FlowWithContextOps.scala:250-340 — grouped/sliding emits equal-length (Seq[Out], Seq[Ctx])
  action groupEmitPair: bool = all {
    groupedElemLen < 2,
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen + 1,
    groupedCtxLen' = groupedCtxLen + 1,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  // SourceWithContext.scala:166-175, FlowWithContext.scala:149-164 — alsoTo/wireTap separates Out and Ctx
  action alsoToElemSide: bool = all {
    alsoToElemCount < 2,
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount + 1,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action alsoToCtxSide: bool = all {
    alsoToCtxCount < 2,
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount + 1,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  // FlowWithContext.scala:130-143 — unsafeDataVia zips 1-in-1-out element with original ctx
  action unsafeDataViaStep: bool = all {
    pairCount < 3,
    pairCount' = pairCount + 1,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = true,
  }

  action idle: bool = all {
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action step: bool = any {
    mapOrFilterPreserveCtx,
    mapConcatDuplicateCtx,
    groupEmitPair,
    alsoToElemSide,
    alsoToCtxSide,
    unsafeDataViaStep,
    idle,
  }

  // --- Invariants ---
  val ctxPreservedAcrossMapAndFilter = not(ctxSwapped)
  val mapConcatDuplicatesOriginCtx = mapConcatOriginCtxKept
  val groupedCtxLenEqualsElemLen = groupedElemLen == groupedCtxLen
  val alsoToSeparatesElemAndCtx = not(alsoToLeakedCtx)
  val unsafeDataViaMaintainsPairing = unsafeViaPaired

  val invariant = and {
    ctxPreservedAcrossMapAndFilter,
    mapConcatDuplicatesOriginCtx,
    groupedCtxLenEqualsElemLen,
    alsoToSeparatesElemAndCtx,
    unsafeDataViaMaintainsPairing,
  }

  // --- Negative-control bug actions ---
  action bugSwapCtxBetweenElements: bool = all {
    pairCount' = pairCount + 1,
    ctxSwapped' = true,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action bugDropCtxOnMapConcat: bool = all {
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded + 1,
    mapConcatOriginCtxKept' = false,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action bugMismatchGroupedCtxLen: bool = all {
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen + 1,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action bugLeakCtxIntoAlsoToElem: bool = all {
    pairCount' = pairCount,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount + 1,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = true,
    unsafeViaPaired' = unsafeViaPaired,
  }

  action bugBreakUnsafeDataViaPairing: bool = all {
    pairCount' = pairCount + 1,
    ctxSwapped' = ctxSwapped,
    mapConcatExpanded' = mapConcatExpanded,
    mapConcatOriginCtxKept' = mapConcatOriginCtxKept,
    groupedElemLen' = groupedElemLen,
    groupedCtxLen' = groupedCtxLen,
    alsoToElemCount' = alsoToElemCount,
    alsoToCtxCount' = alsoToCtxCount,
    alsoToLeakedCtx' = alsoToLeakedCtx,
    unsafeViaPaired' = false,
  }

  action mutantStep: bool = any { step, bugSwapCtxBetweenElements }

  // --- Positive witness runs ---
  run withContextTransformAndSideOpsTest =
    init
      .then(mapOrFilterPreserveCtx)
      .then(mapConcatDuplicateCtx)
      .then(groupEmitPair)
      .then(alsoToElemSide)
      .then(alsoToCtxSide)
      .then(unsafeDataViaStep)
      .expect(and {
        invariant,
        pairCount == 2,
        mapConcatExpanded == 1,
        groupedElemLen == 1,
        groupedCtxLen == 1,
        alsoToElemCount == 1,
        alsoToCtxCount == 1,
      })

  // Witness of the operators that need no side sink (alsoTo / wireTap wait for #1891):
  // the run replayed on the kernel's FlowWithContext stage (#1893).
  run withContextCoreOpsTest =
    init
      .then(mapOrFilterPreserveCtx)
      .then(mapConcatDuplicateCtx)
      .then(groupEmitPair)
      .then(unsafeDataViaStep)
      .expect(and {
        invariant,
        pairCount == 2,
        mapConcatExpanded == 1,
        groupedElemLen == 1,
        groupedCtxLen == 1,
      })

  // --- Negative-control runs ---
  run bugSwapCtxBetweenElementsTest =
    init
      .then(bugSwapCtxBetweenElements)
      .expect(not(ctxPreservedAcrossMapAndFilter) and not(invariant))

  run bugDropCtxOnMapConcatTest =
    init
      .then(bugDropCtxOnMapConcat)
      .expect(not(mapConcatDuplicatesOriginCtx) and not(invariant))

  run bugMismatchGroupedCtxLenTest =
    init
      .then(bugMismatchGroupedCtxLen)
      .expect(not(groupedCtxLenEqualsElemLen) and not(invariant))

  run bugLeakCtxIntoAlsoToElemTest =
    init
      .then(bugLeakCtxIntoAlsoToElem)
      .expect(not(alsoToSeparatesElemAndCtx) and not(invariant))

  run bugBreakUnsafeDataViaPairingTest =
    init
      .then(bugBreakUnsafeDataViaPairing)
      .expect(not(unsafeDataViaMaintainsPairing) and not(invariant))
}
