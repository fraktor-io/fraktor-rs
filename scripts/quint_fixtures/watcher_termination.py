# SPDX-License-Identifier: Apache-2.0
"""RemoteWatcher termination fixtures. Port target for #1226."""

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/watcher_termination_contract.qnt",
    out="crates/remote/kernel/tests/watcher_termination_traces.json",
    runs=("fanOutTest", "addressLossTest"),
    fields=("active", "sent", "notices"),
    mutants=(
        Mutant(
            name="missing_observer",
            edits=(("and not(address)", 'and not(address) and w.observer != "y"'),),
            runs=("fanOutTest",),
        ),
        Mutant(name="address_notice", edits=(("and not(address)", ""),), runs=("addressLossTest",)),
        Mutant(name="retained", edits=(("active.filter(w => w.target != target)", "active"),), runs=("fanOutTest",)),
    ),
)
