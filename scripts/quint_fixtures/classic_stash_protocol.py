"""Classic ActorWithStashSpec witnesses and their independent mutants."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "classic_stash_protocol",
    runs=("stashMessagesTest", "supportProtocolsTest"),
    fields=("queued", "history"),
    mutants=(
        Mutant(
            "stale",
            (('greet and bug != "stale"', "false"),),
            ("stashMessagesTest",),
            violates=("greetingSwitch", "receiveNext"),
        ),
        Mutant(
            "append",
            (('bug == "append"', "true"),),
            ("supportProtocolsTest",),
            violates=("protocolOrder", "receiveNext"),
        ),
    ),
)
