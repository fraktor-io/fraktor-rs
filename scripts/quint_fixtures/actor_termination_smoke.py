"""Replay the model's own smoke run separately from the imported regression suite."""

from quint_fixtures import Fixture
from quint_fixtures.actor_termination import project_world

FIXTURE = Fixture(
    spec="crates/actor/kernel/specs/impl/actor_termination_impl.qnt",
    out="crates/actor/bundle/tests/actor_termination_smoke_traces.json",
    runs=("smokeSpawnTest",),
    fields=("w",),
    project=lambda field, value: project_world(value),
)
