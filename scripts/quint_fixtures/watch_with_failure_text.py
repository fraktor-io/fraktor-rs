"""The fixture of crates/actor/testkit-typed/specs/interface/watch_with_failure_text_contract.qnt (#1574)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor/testkit-typed/specs/interface/watch_with_failure_text_contract.qnt",
    out="crates/actor/testkit-typed/tests/watch_with_failure_text_traces.json",
    runs=("differentMessageTest", "plainAfterMessageTest", "messageAfterPlainTest", "debugValuesTest"),
    fields=("debug", "registered", "stopped", "fromText", "toText"),
    mutants=(
        # Before #1574: the failure named the envelope the typed adapter hands
        # the kernel instead of the actor's message type.
        Mutant(
            "renders_envelope",
            (
                (
                    'if (request == "plain") "None" else if (withDebug) request else "Message"',
                    'if (request == "plain") "None" else if (withDebug) request else "Envelope"',
                ),
            ),
            runs=("differentMessageTest",),
        ),
    ),
)
