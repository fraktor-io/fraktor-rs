"""The fixture of crates/actor-testkit/bundle/specs/interface/test_fsm_ref_decision_contract.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/actor-testkit/bundle/specs/interface/test_fsm_ref_decision_contract.qnt",
    out="crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/queued_restart_traces.json",
    runs=("queuedRestartLetsDirectCallsFinishTest",),
    fields=("decisions", "machine", "observed", "lastCall"),
)
