# SPDX-License-Identifier: Apache-2.0
"""Remote death watch fixture declaration. Port target for #1226."""

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/remote/kernel/specs/interface/remote_death_watch_replies_contract.qnt",
    out="crates/remote/kernel/tests/remote_death_watch_replies_traces.json",
    runs=("identityTest", "terminationTest", "restartTest"),
    fields=("a", "b", "uid", "pendingA", "pendingB", "output"),
    project=project_stream_value,
    mutants=(
        Mutant("duplicate_identity", (('if (pendingA) ["foundA"] else []', '["foundA"]'),), runs=("identityTest",)),
        Mutant(
            "lost_observer",
            (('if (a == 2) ["confirmed1", "confirmed2"]', 'if (a == 2) ["confirmed1"]'),),
            runs=("terminationTest",),
        ),
        Mutant("repeat_rewatch", (("id != uid", "id != 0"),), runs=("restartTest",)),
        Mutant(
            "stale_uid",
            (('if (uid == 22) "quarantine22" else "quarantine11"', '"quarantine11"'),),
            runs=("restartTest",),
        ),
    ),
)
