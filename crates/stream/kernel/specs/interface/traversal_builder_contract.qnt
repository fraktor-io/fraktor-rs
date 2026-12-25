// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of TraversalBuilder wiring, materialized value
// stack evaluation, and async island/attribute nesting (Pekko v2.0.0,
// commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala:51-205,478-481,541,657-676,739-748,816-821,847-881,1312-1330
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Materialization.scala:23-32
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:532-566,590
//
// Model bounds:
//   - Initial unwired output ports: 2 (MAX_SLOTS = 2)
//   - Max matValueStack depth: 2 (covers binary Keep.left/right/both/none + Transform)
//   - Max attribute / island nesting depth: 2
//   - Out of scope: arbitrary graph topology beyond relative slot completion,
//     user closure body semantics beyond side-effect count.
module traversal_builder {
  // Value tags on matValueStack:
  //   0 = NotUsed, 1 = LeftStageMat, 2 = RightStageMat, 3 = BothMat, 4 = TransformedMat
  var unwiredOuts: int
  var isComplete: bool
  var acquireError: bool

  var linearDefaultOffset: int
  var compositeRewireNeeded: bool
  var rewiredFirstTo: bool

  var matStackLen: int
  var matTop: int
  var matSecond: int
  var keepExpectedTop: int

  var transformAppliedCount: int
  var transformExecutedCount: int

  var attrDepth: int
  var islandDepth: int
  var materialized: bool

  action init: bool = all {
    unwiredOuts' = 2,
    isComplete' = false,
    acquireError' = false,
    linearDefaultOffset' = -1,
    compositeRewireNeeded' = false,
    rewiredFirstTo' = false,
    matStackLen' = 0,
    matTop' = 0,
    matSecond' = 0,
    keepExpectedTop' = -1,
    transformAppliedCount' = 0,
    transformExecutedCount' = 0,
    attrDepth' = 0,
    islandDepth' = 0,
    materialized' = false,
  }

  // TraversalBuilder.scala:657-676,1312-1330 — wire one open output port.
  action wireOutSlot: bool = all {
    unwiredOuts > 0,
    not(isComplete),
    unwiredOuts' = unwiredOuts - 1,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:541,847-850 — reject traversal() while unwiredOuts > 0.
  action acquireTraversalWhenIncomplete: bool = all {
    unwiredOuts > 0,
    not(isComplete),
    unwiredOuts' = unwiredOuts,
    isComplete' = false,
    acquireError' = true,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:657-676 — complete builder once all outputs are wired.
  action completeBuilder: bool = all {
    unwiredOuts == 0,
    not(isComplete),
    unwiredOuts' = unwiredOuts,
    isComplete' = true,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:816-821,877-881 — rewire first MaterializeAtomic when composite shifts offset.
  action rewireCompositeInput: bool = all {
    not(isComplete),
    not(compositeRewireNeeded),
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = 1,
    compositeRewireNeeded' = true,
    rewiredFirstTo' = true,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // PhasedFusingActorMaterializer.scala:532-540 — push stage mat value onto matValueStack.
  action emitMaterializeAtomic: bool = all {
    isComplete,
    not(materialized),
    matStackLen < 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen + 1,
    matSecond' = if (matStackLen == 0) 0 else matTop,
    matTop' = if (matStackLen == 0) 1 else 2,
    keepExpectedTop' = -1,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:739-748, Materialization.scala:29 — Keep.left keeps matSecond on reverse-concat stack.
  action applyKeepLeft: bool = all {
    isComplete,
    not(materialized),
    matStackLen == 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = 1,
    matTop' = matSecond,
    matSecond' = 0,
    keepExpectedTop' = matSecond,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:739-748, Materialization.scala:30 — Keep.right keeps matTop.
  action applyKeepRight: bool = all {
    isComplete,
    not(materialized),
    matStackLen == 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = 1,
    matTop' = matTop,
    matSecond' = 0,
    keepExpectedTop' = matTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:175-183, Materialization.scala:31 — Keep.both combines into tuple (tag 3).
  action applyKeepBoth: bool = all {
    isComplete,
    not(materialized),
    matStackLen == 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = 1,
    matTop' = 3,
    matSecond' = 0,
    keepExpectedTop' = 3,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:739-748, Materialization.scala:32 — Keep.none pushes NotUsed (tag 0).
  action applyKeepNone: bool = all {
    isComplete,
    not(materialized),
    matStackLen == 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = 1,
    matTop' = 0,
    matSecond' = 0,
    keepExpectedTop' = 0,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // PhasedFusingActorMaterializer.scala:556-560 — Transform executes side effect even if later popped.
  action applyTransformMat: bool = all {
    isComplete,
    not(materialized),
    matStackLen >= 1,
    transformAppliedCount < 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = 4,
    matSecond' = matSecond,
    keepExpectedTop' = -1,
    transformAppliedCount' = transformAppliedCount + 1,
    transformExecutedCount' = transformExecutedCount + 1,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:478-481,856-869 — PushAttributes wraps EnterIsland when isAsync == true.
  action enterAsyncIsland: bool = all {
    isComplete,
    not(materialized),
    attrDepth < 2,
    islandDepth < 2,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth + 1,
    islandDepth' = islandDepth + 1,
    materialized' = materialized,
  }

  // TraversalBuilder.scala:478-481,856-869 — ExitIsland inside PopAttributes.
  action exitAsyncIsland: bool = all {
    isComplete,
    not(materialized),
    islandDepth > 0,
    attrDepth >= islandDepth,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth - 1,
    islandDepth' = islandDepth - 1,
    materialized' = materialized,
  }

  // PhasedFusingActorMaterializer.scala:590 — final matValueStack has exactly 1 value and balanced nesting.
  action finishMaterialize: bool = all {
    isComplete,
    not(materialized),
    matStackLen == 1,
    islandDepth == 0,
    attrDepth == 0,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = true,
  }

  action idle: bool = all {
    materialized,
    unwiredOuts' = unwiredOuts,
    isComplete' = isComplete,
    acquireError' = acquireError,
    linearDefaultOffset' = linearDefaultOffset,
    compositeRewireNeeded' = compositeRewireNeeded,
    rewiredFirstTo' = rewiredFirstTo,
    matStackLen' = matStackLen,
    matTop' = matTop,
    matSecond' = matSecond,
    keepExpectedTop' = keepExpectedTop,
    transformAppliedCount' = transformAppliedCount,
    transformExecutedCount' = transformExecutedCount,
    attrDepth' = attrDepth,
    islandDepth' = islandDepth,
    materialized' = materialized,
  }

  action step: bool = any {
    wireOutSlot,
    acquireTraversalWhenIncomplete,
    completeBuilder,
    rewireCompositeInput,
    emitMaterializeAtomic,
    applyKeepLeft,
    applyKeepRight,
    applyKeepBoth,
    applyKeepNone,
    applyTransformMat,
    enterAsyncIsland,
    exitAsyncIsland,
    finishMaterialize,
    idle,
  }

  // EARS-STB-001, EARS-STB-002
  val noTraversalWhileUnwired: bool =
    unwiredOuts > 0 implies not(isComplete)

  // EARS-STB-003
  val linearDefaultOffsetConsistent: bool =
    (not(compositeRewireNeeded) implies linearDefaultOffset == -1) and
    (compositeRewireNeeded implies rewiredFirstTo)

  // EARS-STB-004, EARS-STB-005
  val matStackNonNegativeAndFinalOne: bool =
    matStackLen >= 0 and (materialized implies matStackLen == 1)

  // EARS-STB-004
  val keepSelectionMatchesPekko: bool =
    keepExpectedTop != -1 implies matTop == keepExpectedTop

  // EARS-STB-006
  val transformSideEffectPreserved: bool =
    transformExecutedCount == transformAppliedCount

  // EARS-STB-007
  val islandAlwaysInsideAttributes: bool =
    islandDepth >= 0 and attrDepth >= 0 and islandDepth <= attrDepth and
    (materialized implies (islandDepth == 0 and attrDepth == 0))

  val invariant = and {
    noTraversalWhileUnwired,
    linearDefaultOffsetConsistent,
    matStackNonNegativeAndFinalOne,
    keepSelectionMatchesPekko,
    transformSideEffectPreserved,
    islandAlwaysInsideAttributes,
  }

  // --- Witness runs ---

  run wireCompleteAndKeepLeftTest =
    init
      .then(acquireTraversalWhenIncomplete)
      .then(wireOutSlot)
      .then(rewireCompositeInput)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(emitMaterializeAtomic)
      .then(applyKeepLeft)
      .then(finishMaterialize)
      .then(all { assert(invariant), assert(acquireError), assert(matTop == 1), assert(materialized), idle })

  run keepRightBothNoneAndTransformTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(applyTransformMat)
      .then(emitMaterializeAtomic)
      .then(applyKeepRight)
      .then(emitMaterializeAtomic)
      .then(applyKeepBoth)
      .then(emitMaterializeAtomic)
      .then(applyKeepNone)
      .then(finishMaterialize)
      .then(all { assert(invariant), assert(matTop == 0), assert(transformExecutedCount == 1), idle })

  run asyncIslandNestingBalancedTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(enterAsyncIsland)
      .then(emitMaterializeAtomic)
      .then(exitAsyncIsland)
      .then(finishMaterialize)
      .then(all { assert(invariant), assert(islandDepth == 0), assert(attrDepth == 0), idle })

  // --- Negative control runs (mutants) ---

  // EARS-STB-001, EARS-STB-002: completing traversal while unwiredOuts > 0 breaks noTraversalWhileUnwired.
  run bugAcquireIncompleteTraversalTest =
    init
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = true,
        acquireError' = false,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = materialized,
      })
      .expect(not(noTraversalWhileUnwired))

  // EARS-STB-003: changing default offset without composite rewire breaks linearDefaultOffsetConsistent.
  run bugLinearOffsetWithoutCompositeRewireTest =
    init
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = 2,
        compositeRewireNeeded' = false,
        rewiredFirstTo' = false,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = materialized,
      })
      .expect(not(linearDefaultOffsetConsistent))

  // EARS-STB-004: Keep.left returning matTop instead of matSecond breaks keepSelectionMatchesPekko.
  run bugKeepLeftRightSwappedTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(emitMaterializeAtomic)
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = 1,
        matTop' = matTop,
        matSecond' = 0,
        keepExpectedTop' = matSecond,
        transformAppliedCount' = transformAppliedCount,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = materialized,
      })
      .expect(not(keepSelectionMatchesPekko))

  // EARS-STB-005: finishing materialization with stack depth 2 breaks matStackNonNegativeAndFinalOne.
  run bugFinishWithWrongStackDepthTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(emitMaterializeAtomic)
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = true,
      })
      .expect(not(matStackNonNegativeAndFinalOne))

  // EARS-STB-006: skipping Transform side effect breaks transformSideEffectPreserved.
  run bugDropTransformBeforeEvalTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount + 1,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = materialized,
      })
      .expect(not(transformSideEffectPreserved))

  // EARS-STB-006: executing Transform twice for a single application breaks transformSideEffectPreserved.
  run bugDoubleExecuteTransformTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(emitMaterializeAtomic)
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount + 1,
        transformExecutedCount' = transformExecutedCount + 2,
        attrDepth' = attrDepth,
        islandDepth' = islandDepth,
        materialized' = materialized,
      })
      .expect(not(transformSideEffectPreserved))

  // EARS-STB-007: EnterIsland without PushAttributes breaks islandAlwaysInsideAttributes.
  run bugEnterIslandBeforePushAttributesTest =
    init
      .then(wireOutSlot)
      .then(wireOutSlot)
      .then(completeBuilder)
      .then(all {
        unwiredOuts' = unwiredOuts,
        isComplete' = isComplete,
        acquireError' = acquireError,
        linearDefaultOffset' = linearDefaultOffset,
        compositeRewireNeeded' = compositeRewireNeeded,
        rewiredFirstTo' = rewiredFirstTo,
        matStackLen' = matStackLen,
        matTop' = matTop,
        matSecond' = matSecond,
        keepExpectedTop' = keepExpectedTop,
        transformAppliedCount' = transformAppliedCount,
        transformExecutedCount' = transformExecutedCount,
        attrDepth' = 0,
        islandDepth' = 1,
        materialized' = materialized,
      })
      .expect(not(islandAlwaysInsideAttributes))
}


// A completed builder publishes a traversal program. The materialized value
// and transform effects become observable when the whole program is evaluated.
module traversal_builder_replay {
  type Snapshot = {
    unwiredOuts: int,
    complete: bool,
    acquireError: bool,
    linearDefaultOffset: int,
    rewiredFirstTo: bool,
    firstAtomicOffset: int,
    wires: List[int],
    ops: List[str],
    materialized: bool,
    materializationError: bool,
    result: List[int],
    transformHits: int,
    atomicName: str,
  }
  var state: Snapshot
  var values: List[List[int]]
  // The second slot is always atomic. Flattening the first loses tuple and NotUsed boundaries.
  var firstIsScalar: bool
  var scopeName: str
  var keepExpected: List[int]
  var hasKeepExpected: bool

  action createBuilder = all {
    state' = {
      unwiredOuts: 2, complete: false, acquireError: false, linearDefaultOffset: -1, rewiredFirstTo: false,
      firstAtomicOffset: -1, wires: [], ops: [], materialized: false, materializationError: false,
      result: [], transformHits: 0, atomicName: "",
    },
    values' = [[1]],
    firstIsScalar' = true,
    scopeName' = "",
    keepExpected' = [],
    hasKeepExpected' = false,
  }

  action rejectIncomplete = all {
    state.unwiredOuts > 0,
    not(state.complete),
    state' = { ...state, acquireError: true },
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action wireOut = all {
    state.unwiredOuts > 0,
    not(state.complete),
    state' = { ...state, unwiredOuts: state.unwiredOuts - 1 },
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action rewireFirst = all {
    not(state.complete),
    not(state.rewiredFirstTo),
    state' = { ...state, linearDefaultOffset: 1, rewiredFirstTo: true },
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action completeTraversal = all {
    state.unwiredOuts == 0,
    not(state.complete),
    state' = { ...state, complete: true, firstAtomicOffset: state.linearDefaultOffset, wires: [1, 2], ops: ["atomic"] },
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action appendSecond = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 1,
    state' = { ...state, ops: state.ops.append("atomic") },
    values' = values.append([2]),
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = [],
    hasKeepExpected' = false,
  }

  action keepLeft = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 2,
    state' = { ...state, ops: state.ops.append("pop") },
    values' = [values[0]],
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = values[0],
    hasKeepExpected' = true,
  }

  action keepRight = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 2,
    state' = { ...state, ops: state.ops.append("compose") },
    values' = [values[1]],
    firstIsScalar' = true,
    scopeName' = scopeName,
    keepExpected' = values[1],
    hasKeepExpected' = true,
  }

  action keepBoth = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 2,
    state' = { ...state, ops: state.ops.append("compose") },
    values' = [values[0].concat(values[1])],
    firstIsScalar' = false,
    scopeName' = scopeName,
    keepExpected' = values[0].concat(values[1]),
    hasKeepExpected' = true,
  }

  action keepNone = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 2,
    state' = { ...state, ops: state.ops.concat(["pop", "pop", "pushNotUsed"]) },
    values' = [[]],
    firstIsScalar' = false,
    scopeName' = scopeName,
    keepExpected' = [],
    hasKeepExpected' = true,
  }

  action appendTransform = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    values.length() == 1,
    firstIsScalar,
    state' = { ...state, ops: state.ops.append("transform") },
    values' = [[values[0][0] + 100]],
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = [],
    hasKeepExpected' = false,
  }

  action wrapAsyncIsland = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    scopeName == "",
    state' = {
      ...state,
      ops: ["pushAttributes", "enterIsland"].concat(state.ops).concat(["exitIsland", "popAttributes"]),
    },
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = "island",
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action materializePlan = all {
    state.complete,
    not(state.materialized),
    not(state.materializationError),
    val success = values.length() == 1
    all {
      state' = {
        ...state,
        materialized: success,
        materializationError: not(success),
        result: if (success) values[0] else [],
        transformHits: state.ops.foldl(0, (hits, op) => if (op == "transform") hits + 1 else hits),
        atomicName: scopeName,
      },
      values' = values,
      firstIsScalar' = firstIsScalar,
      scopeName' = scopeName,
      keepExpected' = keepExpected,
      hasKeepExpected' = hasKeepExpected,
    }
  }

  action idle = all {
    state.materialized or state.materializationError,
    state' = state,
    values' = values,
    firstIsScalar' = firstIsScalar,
    scopeName' = scopeName,
    keepExpected' = keepExpected,
    hasKeepExpected' = hasKeepExpected,
  }

  action init = createBuilder

  action step = any {
    rejectIncomplete,
    wireOut,
    rewireFirst,
    completeTraversal,
    appendSecond,
    keepLeft,
    keepRight,
    keepBoth,
    keepNone,
    appendTransform,
    wrapAsyncIsland,
    materializePlan,
    idle,
  }

  val noCompleteWhileUnwired =
    state.unwiredOuts > 0 implies not(state.complete)

  val keepSelectionMatchesPekko =
    hasKeepExpected implies (values.length() == 1 and values[0] == keepExpected)

  val materializationStackConsistent =
    (state.materialized implies (state.complete and not(state.materializationError) and values.length() == 1 and state.result == values[0])) and
    (state.materializationError implies (state.complete and not(state.materialized) and values.length() != 1 and state.result == []))

  val invariant = and {
    noCompleteWhileUnwired,
    keepSelectionMatchesPekko,
    materializationStackConsistent,
  }

  action prepareTraversal =
    createBuilder
      .then(rejectIncomplete)
      .then(wireOut)
      .then(rewireFirst)
      .then(wireOut)
      .then(completeTraversal)

  run keepLeftTraversalReplayTest =
    prepareTraversal
      .then(appendSecond)
      .then(keepLeft)
      .then(materializePlan)
      .expect(state.materialized and state.result == [1])

  run keepRightTraversalReplayTest =
    prepareTraversal
      .then(appendTransform)
      .then(appendSecond)
      .then(keepRight)
      .then(materializePlan)
      .expect(state.materialized and state.result == [2] and state.transformHits == 1)

  run keepBothTraversalReplayTest =
    prepareTraversal
      .then(appendTransform)
      .then(appendSecond)
      .then(keepBoth)
      .then(materializePlan)
      .expect(state.materialized and state.result == [101, 2] and state.transformHits == 1)

  run keepNoneTraversalReplayTest =
    prepareTraversal
      .then(appendSecond)
      .then(keepNone)
      .then(materializePlan)
      .expect(state.materialized and state.result == [])

  run asyncIslandTraversalReplayTest =
    prepareTraversal
      .then(wrapAsyncIsland)
      .then(materializePlan)
      .expect(state.materialized and state.result == [1] and state.atomicName == "island")

  run wrongStackDepthTraversalReplayTest =
    prepareTraversal
      .then(appendSecond)
      .then(materializePlan)
      .expect(state.materializationError and not(state.materialized))

  run rejectTupleTransformTest =
    prepareTraversal.then(appendSecond).then(keepBoth).then(appendTransform).fail()

  run rejectSingletonTupleTransformTest =
    prepareTraversal.then(appendSecond).then(keepNone)
      .then(appendSecond).then(keepBoth)
      .expect(values == [[2]])
      .then(appendTransform).fail()

  run transformAfterKeepRightTest =
    prepareTraversal.then(appendSecond).then(keepBoth)
      .then(appendSecond).then(keepRight)
      .then(appendTransform).then(materializePlan)
      .expect(invariant and state.result == [102])
}
