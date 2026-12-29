"""The fixture of crates/actor-typed/kernel/specs/interface/actor_context_system_stub_contract.qnt (#1363)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/actor_context_system_stub_contract.qnt",
    out="crates/actor-typed-testkit/bundle/tests/actor_context_system_stub_traces.json",
    runs=("defaultAddressAndChildReadTest", "terminateAndClosePreserveAddressTest"),
    fields=(
        "systemName",
        "addressProtocol",
        "addressSystem",
        "addressLocal",
        "guardianPath",
        "terminated",
        "actorAlive",
        "childSpawned",
        "lastObservedProtocol",
        "lastObservedSystem",
        "lastObservedTerminated",
    ),
    mutants=(
        # Mutant 1: wrong protocol ("akka" instead of "fraktor").
        Mutant(
            "wrong_protocol",
            (
                ("    addressProtocol' = DefaultProtocol,", '    addressProtocol\' = "akka",'),
                ("    lastObservedProtocol' = DefaultProtocol,", '    lastObservedProtocol\' = "akka",'),
            ),
            runs=("defaultAddressAndChildReadTest",),
        ),
        # Mutant 2: terminate clears the system address.
        Mutant(
            "clears_address_on_terminate",
            (
                (
                    "  // Call `ActorSystemStub::terminate()` (idempotent, preserves address).\n"
                    "  action terminateSystem: bool = all {\n"
                    "    systemName' = systemName,\n"
                    "    addressProtocol' = addressProtocol,\n"
                    "    addressSystem' = addressSystem,",
                    "  // Call `ActorSystemStub::terminate()` (idempotent, preserves address).\n"
                    "  action terminateSystem: bool = all {\n"
                    "    systemName' = systemName,\n"
                    "    addressProtocol' = addressProtocol,\n"
                    '    addressSystem\' = "",',
                ),
            ),
            runs=("terminateAndClosePreserveAddressTest",),
        ),
        # Mutant 3: close flips terminated back to false instead of staying true.
        Mutant(
            "reverts_terminated_on_close",
            (
                (
                    "  // Call `ActorSystemStub::close()` (delegates to `terminate()`, preserves address).\n"
                    "  action closeSystem: bool = all {\n"
                    "    systemName' = systemName,\n"
                    "    addressProtocol' = addressProtocol,\n"
                    "    addressSystem' = addressSystem,\n"
                    "    addressLocal' = addressLocal,\n"
                    "    guardianPath' = guardianPath,\n"
                    "    terminated' = true,",
                    "  // Call `ActorSystemStub::close()` (delegates to `terminate()`, preserves address).\n"
                    "  action closeSystem: bool = all {\n"
                    "    systemName' = systemName,\n"
                    "    addressProtocol' = addressProtocol,\n"
                    "    addressSystem' = addressSystem,\n"
                    "    addressLocal' = addressLocal,\n"
                    "    guardianPath' = guardianPath,\n"
                    "    terminated' = not(terminated),",
                ),
            ),
            runs=("terminateAndClosePreserveAddressTest",),
        ),
    ),
)
