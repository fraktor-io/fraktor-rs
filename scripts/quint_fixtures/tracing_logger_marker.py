"""The fixture of crates/actor/bundle/specs/interface/tracing_logger_marker_contract.qnt (#1354).

Each emitted event's MDC is a Quint map; the fixture writes it as a list of
`[name, text]` pairs in name order, the order the logger writes its fields.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def project(field: str, value: object) -> object:
    """A map as its `[name, text]` pairs in name order; the rest as is."""
    if isinstance(value, dict) and "#map" in value:
        return sorted([project(field, key), project(field, item)] for key, item in value["#map"])
    if isinstance(value, dict):
        return {key: project(field, item) for key, item in value.items()}
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = actor_fixture(
    "tracing_logger_marker",
    runs=("markerPropertiesTest",),
    fields=("emitted",),
    project=project,
    mutants=(
        # Before #1354 the logger wrote no property of the marker.
        Mutant("drops_properties", (("val first = properties", "val first = NONE"),)),
        # Putting the properties after the logger's names lets a property replace them.
        Mutant("properties_last", (("overlay(named, context)", "overlay(overlay(named, properties), context)"),)),
        # Before #1219 completion the logger omitted sourceThread.
        Mutant("drops_source_thread", (('.put("sourceThread", THREAD)', ""),)),
        # Before #1219 completion the logger omitted pekkoTimestamp.
        Mutant("drops_pekko_timestamp", (('.put("pekkoTimestamp", TIMESTAMP)', ""),)),
    ),
)
