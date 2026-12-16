"""Replay the model's own smoke run separately from the imported regression suite."""

from quint_fixtures import Fixture
from quint_fixtures.actor_termination import project_world

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/actor_termination.qnt",
    out="crates/fraktor-actor/tests/actor_termination_smoke_traces.json",
    runs=("smokeSpawnTest",),
    fields=("w",),
    project=lambda field, value: project_world(value),
)
