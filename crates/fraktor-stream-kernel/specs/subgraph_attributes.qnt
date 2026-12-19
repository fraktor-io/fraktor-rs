// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of subgraph attribute inheritance into
// wrapped GraphStage instances (`GraphFragment::from_stage`, `from_partial`,
// `with_attributes`, nested `GraphFragment`, and `ClosedGraph`, #113).
//
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:79-110
//   - stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:126-226
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:861,883-889
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala:125-133
//
// Rust-specific abnormal transitions:
//   (1) deferred: attributes accumulate on GraphFragment/StageNode/ClosedGraph
//       during blueprint assembly and are resolved when materialize creates
//       CreateContext for GraphStage::create_logic_and_materialized_value.
//   (2) Drop: GraphFragment::from_partial transfers PartialGraph attributes so
//       with_attributes replaces them rather than leaking stale inner entries.
//   (3) re-entry: repeated materializations read immutable ClosedGraph/StageNode
//       attributes without mutating stored attribute lists.
module subgraph_attributes {
  // Dispatcher / name tags:
  //   0 = unset, 1 = stage, 2 = fragment, 3 = replaced fragment, 4 = outer fragment, 5 = closed graph
  type State = {
    phase: int,
    stageDisp: int,
    fragDisp: int,
    outerDisp: int,
    closedDisp: int,
    fragAsync: bool,
    outerCancelFail: bool,
    fragSupervisionResume: bool,
    replaced: bool,
    observedDisp: int,
    observedAsync: bool,
    observedCancelFail: bool,
    observedSupervisionResume: bool,
    observedNameOuter: int,
    observedNameInner: int,
  }

  var st: State

  pure val initial: State = {
    phase: 0,
    stageDisp: 0,
    fragDisp: 0,
    outerDisp: 0,
    closedDisp: 0,
    fragAsync: false,
    outerCancelFail: false,
    fragSupervisionResume: false,
    replaced: false,
    observedDisp: 0,
    observedAsync: false,
    observedCancelFail: false,
    observedSupervisionResume: false,
    observedNameOuter: 0,
    observedNameInner: 0,
  }

  // Most-specific lookup over a most-specific-first layer list (`AttributeLookup::resolve_most_specific`
  // over the list `Attributes::and` stacks): the first set tag wins, 0 = unset.
  pure def mostSpecific(layers: List[int]): int =
    layers.foldl(0, (found, tag) => if (found > 0) found else tag)

  // Stage-local attributes are innermost, then the fragment, the outer fragment and the closed graph.
  pure def expectedDisp(s: State): int =
    mostSpecific([s.stageDisp, s.fragDisp, s.outerDisp, s.closedDisp])

  pure def expectedOuterName(s: State): int =
    if (s.closedDisp > 0) s.closedDisp
    else if (s.outerDisp > 0) s.outerDisp
    else if (s.fragDisp > 0) s.fragDisp
    else s.stageDisp

  pure def expectedInnerName(s: State): int =
    if (s.stageDisp > 0) s.stageDisp
    else if (s.fragDisp > 0) s.fragDisp
    else if (s.outerDisp > 0) s.outerDisp
    else s.closedDisp

  action init: bool = st' = initial

  // GraphFragment::from_stage(stage) with no stage-local attributes.
  action wrapStage: bool = all {
    st.phase == 0,
    st' = { ...st, phase: 1 },
  }

  // GraphDsl::add_with_attributes(stage, stage_attrs) inside a fragment.
  action wrapStageWithAttr: bool = all {
    st.phase == 0,
    st' = { ...st, phase: 1, stageDisp: 1 },
  }

  // Attach attributes to the fragment (dispatcher=2, async_boundary, supervision=Resume).
  action attachFragmentAttrs: bool = all {
    st.phase == 1,
    st' = {
      ...st,
      phase: 2,
      fragDisp: 2,
      fragAsync: true,
      fragSupervisionResume: true,
    },
  }

  // GraphFragment::from_partial(p).with_attributes(replaced) replaces old partial attrs (2 -> 3, async cleared).
  action replaceViaFromPartial: bool = all {
    st.phase == 2,
    st.fragDisp == 2,
    st' = {
      ...st,
      fragDisp: 3,
      fragAsync: false,
      replaced: true,
    },
  }

  // Embed inner fragment in an outer GraphFragment with dispatcher=4 and CancellationStrategy::FailStage.
  action embedInOuterFragment: bool = all {
    st.phase == 1 or st.phase == 2,
    st' = {
      ...st,
      phase: 3,
      outerDisp: 4,
      outerCancelFail: true,
    },
  }

  // Build ClosedGraph with outer attributes (dispatcher=5, name=5).
  action buildClosedWithAttrs: bool = all {
    st.phase == 2 or st.phase == 3,
    st' = {
      ...st,
      phase: 4,
      closedDisp: 5,
    },
  }

  // Materialize ClosedGraph and deliver inherited CreateContext to wrapped GraphStage.
  action materialize: bool = all {
    st.phase == 4,
    st' = {
      ...st,
      phase: 5,
      observedDisp: expectedDisp(st),
      observedAsync: st.fragAsync,
      observedCancelFail: st.outerCancelFail,
      observedSupervisionResume: st.fragSupervisionResume,
      observedNameOuter: expectedOuterName(st),
      observedNameInner: expectedInnerName(st),
    },
  }

  // Stutter transition after materialization to avoid Apalache deadlock.
  action finished: bool = all {
    st.phase == 5,
    st' = st,
  }

  action step: bool = any {
    wrapStage,
    wrapStageWithAttr,
    attachFragmentAttrs,
    replaceViaFromPartial,
    embedInOuterFragment,
    buildClosedWithAttrs,
    materialize,
    finished,
  }

  // Invariants
  val mostSpecificDispWins =
    (st.phase == 5) implies (st.observedDisp == expectedDisp(st))

  val outerCancelReachesStage =
    (st.phase == 5) implies (st.observedCancelFail == st.outerCancelFail)

  val supervisionReachesStage =
    (st.phase == 5) implies (st.observedSupervisionResume == st.fragSupervisionResume)

  val asyncReachesStage =
    (st.phase == 5) implies (st.observedAsync == st.fragAsync)

  val fromPartialReplacesOldAttrs =
    st.replaced implies (st.fragDisp == 3 and not(st.fragAsync))

  // Resolving a stacked list equals resolving the inner layers and falling back to the outer ones
  // (Lean: most_specific_concat_prefers_front). Inner = stage + fragment, outer = outer fragment + closed graph.
  val concatLookupPrefersFront = {
    val inner = [st.stageDisp, st.fragDisp]
    val outer = [st.outerDisp, st.closedDisp]
    mostSpecific(inner.concat(outer)) == (if (mostSpecific(inner) > 0) mostSpecific(inner) else mostSpecific(outer))
  }

  val nameOrderOutermostFirst =
    (st.phase == 5) implies (
      st.observedNameOuter == expectedOuterName(st) and
      st.observedNameInner == expectedInnerName(st)
    )

  val invariant = and {
    mostSpecificDispWins,
    outerCancelReachesStage,
    supervisionReachesStage,
    asyncReachesStage,
    fromPartialReplacesOldAttrs,
    concatLookupPrefersFront,
    nameOrderOutermostFirst,
  }

  // Positive witness runs
  run fromStageNestedInheritanceTest =
    init
      .then(wrapStage)
      .then(attachFragmentAttrs)
      .then(embedInOuterFragment)
      .then(buildClosedWithAttrs)
      .then(materialize)
      .expect(and {
        invariant,
        st.observedDisp == 2,
        st.observedAsync,
        st.observedCancelFail,
        st.observedSupervisionResume,
        st.observedNameOuter == 5,
        st.observedNameInner == 2,
      })

  run fromPartialReplaceAttributesTest =
    init
      .then(wrapStage)
      .then(attachFragmentAttrs)
      .then(replaceViaFromPartial)
      .then(buildClosedWithAttrs)
      .then(materialize)
      .expect(and {
        invariant,
        st.observedDisp == 3,
        not(st.observedAsync),
        st.observedSupervisionResume,
        st.observedNameOuter == 5,
        st.observedNameInner == 3,
      })

  run stageOwnAttrBeatsSubgraphTest =
    init
      .then(wrapStageWithAttr)
      .then(attachFragmentAttrs)
      .then(embedInOuterFragment)
      .then(buildClosedWithAttrs)
      .then(materialize)
      .expect(and {
        invariant,
        st.observedDisp == 1,
        st.observedCancelFail,
        st.observedNameOuter == 5,
        st.observedNameInner == 1,
      })
}
