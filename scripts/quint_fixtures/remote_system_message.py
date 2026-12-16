"""Project the two-sender trace to the delivery window and receiver judgments."""

from quint_fixtures import Fixture, project_stream_value


def receipt(field, delivery):
    state = project_stream_value(field, {key: delivery[key] for key in ("highest", "firstSender", "otherSender")})
    reception = delivery["reception"]
    if reception["tag"] == "Received":
        value = project_stream_value(field, reception["value"])
        value["kind"] = value["kind"]["tag"]
        state["receipt"] = value
    elif reception["tag"] != "NoReception":
        raise ValueError(reception)
    return state


FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_system_message.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_system_message_traces.json",
    fields=("delivery",),
    runs=("duplicateGapAndSenderIsolationTest", "bugDeliverDuplicateTest", "bugShareSequenceAcrossSendersTest"),
    project=receipt,
)
