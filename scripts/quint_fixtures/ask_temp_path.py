# SPDX-License-Identifier: Apache-2.0
"""The fixture of crates/actor/bundle/specs/interface/ask_temp_path_contract.qnt (#126).

Positive runs exercise temporary reply-to actor naming for ActorRef vs
ActorSelection asks (GAP-ASK-005) and post-completion path preservation
(GAP-ASK-006). Negative controls replay prefix-swap and post-completion
path-drop defects so the Rust MBT test proves the real implementation rejects
each defect.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "encodeTargetNameActorRefAndSelectionTest",
    "properPathAfterPromiseTerminatedTest",
    "selectionProperPathAfterPromiseTerminatedTest",
)

FIELDS = (
    "phase",
    "registered",
    "askKind",
    "target",
    "tempNamePrefix",
    "pathContainsTarget",
    "lastPathReadAfterComplete",
    "readPathHasTarget",
)

FIXTURE = actor_fixture(
    "ask_temp_path",
    runs=RUNS,
    fields=FIELDS,
    mutants=(
        Mutant(name="ref_uses_selection_prefix", edits=(), runs=("bugRefUsesSelectionPrefixTest",)),
        Mutant(name="selection_uses_ref_prefix", edits=(), runs=("bugSelectionUsesRefPrefixTest",)),
        Mutant(name="complete_drops_path", edits=(), runs=("bugCompleteDropsPathTest",)),
    ),
)
