# SPDX-License-Identifier: Apache-2.0
"""Classic context death watch for a typed child. Port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/classic_typed_watch_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/classic_typed_watch_traces.json",
    runs=("watchedTest", "cancelledTest", "renewedTest"),
    fields=("stopped", "watching", "notices"),
    mutants=(
        Mutant("wrong_child", (('notices.append("child")', 'notices.append("sibling")'),), runs=("watchedTest",)),
        Mutant("late_notice", (("else notices", 'else notices.append("child")'),), runs=("cancelledTest",)),
    ),
)
