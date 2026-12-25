// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of Attributes priority resolution, `and`
// composition, mandatory lookup, nameLifted ordering, isAsync detection, and
// fromMaterializer inner-wins merging (Pekko v2.0.0,
// commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:54-347
//   - stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:495,511-512,567-572
//   - stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:68-72
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:400
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:529
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:167
//
// Model bounds:
//   - Scope stack depth: 0 (materializer defaults) .. 3 (graph -> stage -> fromMaterializer inner)
//   - Attribute value tags: 0 = unset, 1 = default, 2 = graph, 3 = stage, 4 = inner
//   - Name tags: 0 = unset, 2 = outer graph name, 3 = inner stage name
//   - Out of scope: arbitrary user-defined Attribute subclasses and SupervisionStrategy closures.
module attributes_resolution {
  var defaultDisp: int
  var defaultBuf: int

  var graphDisp: int
  var graphBuf: int
  var graphHasAsync: bool

  var stageDisp: int
  var stageBuf: int
  var stageHasAsync: bool

  var innerDisp: int
  var stackDepth: int

  var resolvedMostDisp: int
  var resolvedLeastDisp: int
  var resolvedMandatoryBuf: int
  var mandatoryMissingError: bool
  // Actual outer-to-inner concatenated name tag sequence (e.g., nameFirst=2, nameSecond=3 for "outer-inner")
  var nameFirst: int
  var nameSecond: int
  var sectionIsAsync: bool
  var fromMatInnerWins: bool

  pure def expectedMostDisp(depth: int, d: int, g: int, s: int, i: int): int =
    if (depth >= 3 and i > 0) i
    else if (depth >= 2 and s > 0) s
    else if (depth >= 1 and g > 0) g
    else d

  pure def expectedMandatoryBuf(depth: int, d: int, g: int, s: int): int =
    if (depth >= 2 and s > 0) s
    else if (depth >= 1 and g > 0) g
    else d

  pure def expectedSectionAsync(depth: int, gDisp: int, gAsync: bool, sDisp: int, sAsync: bool, iDisp: int): bool =
    (depth >= 1 and (gAsync or gDisp > 0)) or
    (depth >= 2 and (sAsync or sDisp > 0)) or
    (depth >= 3 and iDisp > 0)

  action init: bool = all {
    defaultDisp' = 1,
    defaultBuf' = 1,
    graphDisp' = 0,
    graphBuf' = 0,
    graphHasAsync' = false,
    stageDisp' = 0,
    stageBuf' = 0,
    stageHasAsync' = false,
    innerDisp' = 0,
    stackDepth' = 0,
    resolvedMostDisp' = 1,
    resolvedLeastDisp' = 1,
    resolvedMandatoryBuf' = 1,
    mandatoryMissingError' = false,
    nameFirst' = 0,
    nameSecond' = 0,
    sectionIsAsync' = false,
    fromMatInnerWins' = false,
  }

  // PhasedFusingActorMaterializer.scala:495,567-572 — defaultAttributes.and(graphAttributes).
  action pushGraphAttributes: bool = all {
    stackDepth == 0,
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = 2,
    graphBuf' = 2,
    graphHasAsync' = false,
    stageDisp' = 0,
    stageBuf' = 0,
    stageHasAsync' = false,
    innerDisp' = 0,
    stackDepth' = 1,
    resolvedMostDisp' = 2,
    resolvedLeastDisp' = defaultDisp,
    resolvedMandatoryBuf' = 2,
    mandatoryMissingError' = mandatoryMissingError,
    nameFirst' = 2,
    nameSecond' = 0,
    sectionIsAsync' = true,
    fromMatInnerWins' = false,
  }

  // Attributes.scala:81-92 — section carrying AsyncBoundary without Dispatcher is still isAsync.
  action pushGraphAsyncBoundaryOnly: bool = all {
    stackDepth == 0,
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = 0,
    graphBuf' = 0,
    graphHasAsync' = true,
    stageDisp' = 0,
    stageBuf' = 0,
    stageHasAsync' = false,
    innerDisp' = 0,
    stackDepth' = 1,
    resolvedMostDisp' = defaultDisp,
    resolvedLeastDisp' = defaultDisp,
    resolvedMandatoryBuf' = defaultBuf,
    mandatoryMissingError' = mandatoryMissingError,
    nameFirst' = 0,
    nameSecond' = 0,
    sectionIsAsync' = true,
    fromMatInnerWins' = false,
  }

  // Attributes.scala:179-205,210-226 — stage attributes override graph attributes; nameLifted stays outer-first.
  action pushStageAttributes: bool = all {
    stackDepth == 1,
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = graphDisp,
    graphBuf' = graphBuf,
    graphHasAsync' = graphHasAsync,
    stageDisp' = 3,
    stageBuf' = 3,
    stageHasAsync' = false,
    innerDisp' = 0,
    stackDepth' = 2,
    resolvedMostDisp' = 3,
    resolvedLeastDisp' = defaultDisp,
    resolvedMandatoryBuf' = 3,
    mandatoryMissingError' = mandatoryMissingError,
    nameFirst' = if (nameFirst > 0) nameFirst else 3,
    nameSecond' = if (nameFirst > 0) 3 else 0,
    sectionIsAsync' = true,
    fromMatInnerWins' = false,
  }

  // FromMaterializationSpec.scala:30-320 — inner explicit attributes override outer inherited attributes.
  action fromMaterializerMerge: bool = all {
    stackDepth == 2,
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = graphDisp,
    graphBuf' = graphBuf,
    graphHasAsync' = graphHasAsync,
    stageDisp' = stageDisp,
    stageBuf' = stageBuf,
    stageHasAsync' = stageHasAsync,
    innerDisp' = 4,
    stackDepth' = 3,
    resolvedMostDisp' = 4,
    resolvedLeastDisp' = defaultDisp,
    resolvedMandatoryBuf' = expectedMandatoryBuf(2, defaultBuf, graphBuf, stageBuf),
    mandatoryMissingError' = mandatoryMissingError,
    nameFirst' = nameFirst,
    nameSecond' = nameSecond,
    sectionIsAsync' = true,
    fromMatInnerWins' = true,
  }

  // PhasedFusingActorMaterializer.scala:567-572 — PopAttributes restores parent scope.
  action popAttributes: bool = all {
    stackDepth > 0,
    val nextDepth = stackDepth - 1
    val nextGraphDisp = if (nextDepth >= 1) graphDisp else 0
    val nextGraphBuf = if (nextDepth >= 1) graphBuf else 0
    val nextGraphAsync = if (nextDepth >= 1) graphHasAsync else false
    val nextStageDisp = if (nextDepth >= 2) stageDisp else 0
    val nextStageBuf = if (nextDepth >= 2) stageBuf else 0
    val nextStageAsync = if (nextDepth >= 2) stageHasAsync else false
    val nextInnerDisp = 0
    val nextNameFirst = if (nextDepth >= 1 and nextGraphDisp > 0) 2 else if (nextDepth >= 2 and nextStageDisp > 0) 3 else 0
    val nextNameSecond = if (nextDepth >= 2 and nextGraphDisp > 0 and nextStageDisp > 0) 3 else 0
    all {
      defaultDisp' = defaultDisp,
      defaultBuf' = defaultBuf,
      graphDisp' = nextGraphDisp,
      graphBuf' = nextGraphBuf,
      graphHasAsync' = nextGraphAsync,
      stageDisp' = nextStageDisp,
      stageBuf' = nextStageBuf,
      stageHasAsync' = nextStageAsync,
      innerDisp' = nextInnerDisp,
      stackDepth' = nextDepth,
      resolvedMostDisp' = expectedMostDisp(nextDepth, defaultDisp, nextGraphDisp, nextStageDisp, nextInnerDisp),
      resolvedLeastDisp' = defaultDisp,
      resolvedMandatoryBuf' = expectedMandatoryBuf(nextDepth, defaultBuf, nextGraphBuf, nextStageBuf),
      mandatoryMissingError' = mandatoryMissingError,
      nameFirst' = nextNameFirst,
      nameSecond' = nextNameSecond,
      sectionIsAsync' = expectedSectionAsync(nextDepth, nextGraphDisp, nextGraphAsync, nextStageDisp, nextStageAsync, nextInnerDisp),
      fromMatInnerWins' = false,
    }
  }

  // Attributes.scala:153-163 — missing mandatoryAttribute query fails cleanly while defaults remain intact.
  action queryMissingMandatory: bool = all {
    not(mandatoryMissingError),
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = graphDisp,
    graphBuf' = graphBuf,
    graphHasAsync' = graphHasAsync,
    stageDisp' = stageDisp,
    stageBuf' = stageBuf,
    stageHasAsync' = stageHasAsync,
    innerDisp' = innerDisp,
    stackDepth' = stackDepth,
    resolvedMostDisp' = resolvedMostDisp,
    resolvedLeastDisp' = resolvedLeastDisp,
    resolvedMandatoryBuf' = resolvedMandatoryBuf,
    mandatoryMissingError' = true,
    nameFirst' = nameFirst,
    nameSecond' = nameSecond,
    sectionIsAsync' = sectionIsAsync,
    fromMatInnerWins' = fromMatInnerWins,
  }

  action idle: bool = all {
    defaultDisp' = defaultDisp,
    defaultBuf' = defaultBuf,
    graphDisp' = graphDisp,
    graphBuf' = graphBuf,
    graphHasAsync' = graphHasAsync,
    stageDisp' = stageDisp,
    stageBuf' = stageBuf,
    stageHasAsync' = stageHasAsync,
    innerDisp' = innerDisp,
    stackDepth' = stackDepth,
    resolvedMostDisp' = resolvedMostDisp,
    resolvedLeastDisp' = resolvedLeastDisp,
    resolvedMandatoryBuf' = resolvedMandatoryBuf,
    mandatoryMissingError' = mandatoryMissingError,
    nameFirst' = nameFirst,
    nameSecond' = nameSecond,
    sectionIsAsync' = sectionIsAsync,
    fromMatInnerWins' = fromMatInnerWins,
  }

  action step: bool = any {
    pushGraphAttributes,
    pushGraphAsyncBoundaryOnly,
    pushStageAttributes,
    fromMaterializerMerge,
    popAttributes,
    queryMissingMandatory,
    idle,
  }

  // EARS-SAR-001, EARS-SAR-002, EARS-SAR-006, EARS-SAR-007
  val mostSpecificWinsOverDefault: bool =
    resolvedMostDisp == expectedMostDisp(stackDepth, defaultDisp, graphDisp, stageDisp, innerDisp)

  // EARS-SAR-001
  val leastSpecificMatchesTail: bool =
    resolvedLeastDisp == defaultDisp

  // EARS-SAR-003
  val mandatoryAlwaysPresentAfterDefaults: bool =
    resolvedMandatoryBuf == expectedMandatoryBuf(stackDepth, defaultBuf, graphBuf, stageBuf) and
    resolvedMandatoryBuf > 0

  // EARS-SAR-004: outer graph name (2) always precedes inner stage name (3) in nameLifted
  val nameConcatOutermostFirst: bool =
    (stackDepth >= 2 and graphDisp > 0 and stageDisp > 0) implies (nameFirst == 2 and nameSecond == 3)

  // EARS-SAR-005
  val isAsyncMatchesBoundaryOrDispatcher: bool =
    sectionIsAsync == expectedSectionAsync(stackDepth, graphDisp, graphHasAsync, stageDisp, stageHasAsync, innerDisp)

  // EARS-SAR-008
  val fromMaterializerInnerOverridesOuter: bool =
    (stackDepth == 3 and innerDisp > 0) implies (resolvedMostDisp == innerDisp and fromMatInnerWins)

  val invariant = and {
    mostSpecificWinsOverDefault,
    leastSpecificMatchesTail,
    mandatoryAlwaysPresentAfterDefaults,
    nameConcatOutermostFirst,
    isAsyncMatchesBoundaryOrDispatcher,
    fromMaterializerInnerOverridesOuter,
  }

  // --- Witness runs ---

  run nestedScopePushPopAndFromMaterializerTest =
    init
      .then(pushGraphAttributes)
      .then(pushStageAttributes)
      .then(fromMaterializerMerge)
      .expect(invariant and resolvedMostDisp == 4 and resolvedLeastDisp == 1 and nameFirst == 2 and nameSecond == 3)
      .then(popAttributes)
      .expect(invariant and resolvedMostDisp == 3)
      .then(popAttributes)
      .expect(invariant and resolvedMostDisp == 2 and nameFirst == 2 and nameSecond == 0)
      .then(popAttributes)
      .expect(invariant and resolvedMostDisp == 1 and not(sectionIsAsync))

  run asyncBoundaryOnlyAndMandatoryQueryTest =
    init
      .then(pushGraphAsyncBoundaryOnly)
      .then(queryMissingMandatory)
      .expect(invariant and sectionIsAsync and mandatoryMissingError and resolvedMandatoryBuf == 1)

  // --- Negative control runs (mutants) ---

  // EARS-SAR-001, EARS-SAR-002, EARS-SAR-006, EARS-SAR-007: `and` keeping outer over inner breaks mostSpecificWinsOverDefault.
  run bugAndPrependsWrongOrderTest =
    init
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = 2,
        graphBuf' = 2,
        graphHasAsync' = false,
        stageDisp' = 0,
        stageBuf' = 0,
        stageHasAsync' = false,
        innerDisp' = 0,
        stackDepth' = 1,
        resolvedMostDisp' = defaultDisp,
        resolvedLeastDisp' = defaultDisp,
        resolvedMandatoryBuf' = 2,
        mandatoryMissingError' = false,
        nameFirst' = 2,
        nameSecond' = 0,
        sectionIsAsync' = true,
        fromMatInnerWins' = false,
      })
      .expect(not(mostSpecificWinsOverDefault))

  // EARS-SAR-006: PopAttributes failing to restore parent scope breaks mostSpecificWinsOverDefault.
  run bugPopFailsToRestoreParentScopeTest =
    init
      .then(pushGraphAttributes)
      .then(pushStageAttributes)
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = graphDisp,
        graphBuf' = graphBuf,
        graphHasAsync' = graphHasAsync,
        stageDisp' = 0,
        stageBuf' = 0,
        stageHasAsync' = false,
        innerDisp' = 0,
        stackDepth' = 1,
        resolvedMostDisp' = 3,
        resolvedLeastDisp' = defaultDisp,
        resolvedMandatoryBuf' = 2,
        mandatoryMissingError' = false,
        nameFirst' = 2,
        nameSecond' = 0,
        sectionIsAsync' = true,
        fromMatInnerWins' = false,
      })
      .expect(not(mostSpecificWinsOverDefault))

  // EARS-SAR-001: getFirst returning most-specific head instead of least-specific tail breaks leastSpecificMatchesTail.
  run bugGetFirstReturnsHeadTest =
    init
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = 2,
        graphBuf' = 2,
        graphHasAsync' = false,
        stageDisp' = 0,
        stageBuf' = 0,
        stageHasAsync' = false,
        innerDisp' = 0,
        stackDepth' = 1,
        resolvedMostDisp' = 2,
        resolvedLeastDisp' = 2,
        resolvedMandatoryBuf' = 2,
        mandatoryMissingError' = false,
        nameFirst' = 2,
        nameSecond' = 0,
        sectionIsAsync' = true,
        fromMatInnerWins' = false,
      })
      .expect(not(leastSpecificMatchesTail))

  // EARS-SAR-003: dropping mandatory attribute from defaults breaks mandatoryAlwaysPresentAfterDefaults.
  run bugMandatoryMissingFromDefaultsTest =
    init
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = graphDisp,
        graphBuf' = graphBuf,
        graphHasAsync' = graphHasAsync,
        stageDisp' = stageDisp,
        stageBuf' = stageBuf,
        stageHasAsync' = stageHasAsync,
        innerDisp' = innerDisp,
        stackDepth' = stackDepth,
        resolvedMostDisp' = resolvedMostDisp,
        resolvedLeastDisp' = resolvedLeastDisp,
        resolvedMandatoryBuf' = 0,
        mandatoryMissingError' = true,
        nameFirst' = nameFirst,
        nameSecond' = nameSecond,
        sectionIsAsync' = sectionIsAsync,
        fromMatInnerWins' = fromMatInnerWins,
      })
      .expect(not(mandatoryAlwaysPresentAfterDefaults))

  // EARS-SAR-004: nameLifted joining innermost-first (3-2 instead of 2-3) breaks nameConcatOutermostFirst.
  run bugNameLiftedInnermostFirstTest =
    init
      .then(pushGraphAttributes)
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = graphDisp,
        graphBuf' = graphBuf,
        graphHasAsync' = graphHasAsync,
        stageDisp' = 3,
        stageBuf' = 3,
        stageHasAsync' = false,
        innerDisp' = 0,
        stackDepth' = 2,
        resolvedMostDisp' = 3,
        resolvedLeastDisp' = defaultDisp,
        resolvedMandatoryBuf' = 3,
        mandatoryMissingError' = false,
        nameFirst' = 3,
        nameSecond' = 2,
        sectionIsAsync' = true,
        fromMatInnerWins' = false,
      })
      .expect(not(nameConcatOutermostFirst))

  // EARS-SAR-005: isAsync ignoring Dispatcher breaks isAsyncMatchesBoundaryOrDispatcher.
  run bugIsAsyncIgnoresDispatcherTest =
    init
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = 2,
        graphBuf' = 2,
        graphHasAsync' = false,
        stageDisp' = 0,
        stageBuf' = 0,
        stageHasAsync' = false,
        innerDisp' = 0,
        stackDepth' = 1,
        resolvedMostDisp' = 2,
        resolvedLeastDisp' = defaultDisp,
        resolvedMandatoryBuf' = 2,
        mandatoryMissingError' = false,
        nameFirst' = 2,
        nameSecond' = 0,
        sectionIsAsync' = false,
        fromMatInnerWins' = false,
      })
      .expect(not(isAsyncMatchesBoundaryOrDispatcher))

  // EARS-SAR-008: outer attributes overriding fromMaterializer inner breaks fromMaterializerInnerOverridesOuter.
  run bugOuterOverridesFromMaterializerInnerTest =
    init
      .then(pushGraphAttributes)
      .then(pushStageAttributes)
      .then(all {
        defaultDisp' = defaultDisp,
        defaultBuf' = defaultBuf,
        graphDisp' = graphDisp,
        graphBuf' = graphBuf,
        graphHasAsync' = graphHasAsync,
        stageDisp' = stageDisp,
        stageBuf' = stageBuf,
        stageHasAsync' = stageHasAsync,
        innerDisp' = 4,
        stackDepth' = 3,
        resolvedMostDisp' = 3,
        resolvedLeastDisp' = defaultDisp,
        resolvedMandatoryBuf' = 3,
        mandatoryMissingError' = false,
        nameFirst' = nameFirst,
        nameSecond' = nameSecond,
        sectionIsAsync' = true,
        fromMatInnerWins' = false,
      })
      .expect(not(fromMaterializerInnerOverridesOuter))
}
