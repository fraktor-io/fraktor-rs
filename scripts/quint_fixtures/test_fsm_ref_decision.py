"""The fixture of crates/actor/bundle/specs/test_fsm_ref_decision.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/actor/bundle/specs/test_fsm_ref_decision.qnt",
    out="crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/queued_restart_traces.json",
    runs=("queuedRestartLetsDirectCallsFinishTest",),
    fields=("decisions", "machine", "observed", "lastCall"),
)
