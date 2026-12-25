# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/stream/kernel/specs/interface/subgraph_attributes_contract.qnt` (#113)."""

from quint_fixtures import Mutant, stream_fixture

FIXTURE = stream_fixture(
    "subgraph_attributes",
    runs=("fromStageNestedInheritanceTest", "fromPartialReplaceAttributesTest", "stageOwnAttrBeatsSubgraphTest"),
    fields=("st",),
    mutants=(
        Mutant(
            name="drop_subgraph_propagation",
            edits=(("      observedCancelFail: st.outerCancelFail,", "      observedCancelFail: false,"),),
            runs=("fromStageNestedInheritanceTest",),
            violates=("outerCancelReachesStage", "materialize"),
        ),
        Mutant(
            name="outer_overrides_inner",
            edits=(("      observedDisp: expectedDisp(st),", "      observedDisp: st.closedDisp,"),),
            runs=("fromStageNestedInheritanceTest",),
            violates=("mostSpecificDispWins", "materialize"),
        ),
        Mutant(
            name="with_attributes_keeps_old_attr",
            edits=(("      fragDisp: 3,", "      fragDisp: 2,"),),
            runs=("fromPartialReplaceAttributesTest",),
            violates=("fromPartialReplacesOldAttrs", "replaceViaFromPartial"),
        ),
        # Pre-fix `from_partial`: the fragment accessor reports the replacement, but the wrapped
        # PartialGraph still holds the dispatcher, name and async boundary of attachFragmentAttrs
        # (tag 2) and they surface, innermost below stage-local attributes, at materialization.
        Mutant(
            name="from_partial_retains_partial_attrs",
            edits=(
                (
                    "      observedDisp: expectedDisp(st),",
                    "      observedDisp: if (st.replaced and st.stageDisp == 0) 2 else expectedDisp(st),",
                ),
                ("      observedAsync: st.fragAsync,", "      observedAsync: st.fragAsync or st.replaced,"),
                (
                    "      observedNameInner: expectedInnerName(st),",
                    "      observedNameInner: if (st.replaced and st.stageDisp == 0) 2 else expectedInnerName(st),",
                ),
            ),
            runs=("fromPartialReplaceAttributesTest",),
            violates=("asyncReachesStage", "materialize"),
        ),
        # Inherited supervision is dropped: the stage keeps the default stopping decider.
        Mutant(
            name="drop_inherited_supervision",
            edits=(
                (
                    "      observedSupervisionResume: st.fragSupervisionResume,",
                    "      observedSupervisionResume: false,",
                ),
            ),
            runs=("fromStageNestedInheritanceTest",),
            violates=("supervisionReachesStage", "materialize"),
        ),
        # The lookup lets the last (least specific) set layer win instead of the first.
        Mutant(
            name="lookup_prefers_back",
            edits=(
                (
                    "    layers.foldl(0, (found, tag) => if (found > 0) found else tag)",
                    "    layers.foldl(0, (found, tag) => if (tag > 0) tag else found)",
                ),
            ),
            runs=("fromStageNestedInheritanceTest",),
            violates=("concatLookupPrefersFront", "embedInOuterFragment"),
        ),
    ),
)
