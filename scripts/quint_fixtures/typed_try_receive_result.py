"""The fixture of crates/actor-typed/kernel/specs/interface/typed_try_receive_result_contract.qnt (#2195)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/actor-typed/kernel/specs/interface/typed_try_receive_result_contract.qnt",
    out="crates/actor-testkit-typed/bundle/tests/typed_try_receive_result_traces.json",
    runs=(
        "deferredErrTest",
        "receiveErrThenPostStopOkTest",
        "receiveErrThenPostStopErrTest",
        "receiveErrThenPreRestartErrTest",
    ),
    fields=("phase", "startFailed", "receiveFailed", "signalErr", "propagatedErr"),
    mutants=(
        # Bug: `interpret_signal(...)?; self.behavior = Behaviors::stopped();`
        # skips the `Stopped` transition when `PostStop` or `PreRestart` returns `Err`.
        Mutant(
            "signal_err_leaves_behavior_alive",
            (
                ('    val nextPhase = "Stopped"', '    val nextPhase = "Running"'),
                ('    val nextPhaseRestart = "Stopped"', '    val nextPhaseRestart = "Running"'),
            ),
            runs=("receiveErrThenPostStopErrTest", "receiveErrThenPreRestartErrTest"),
        ),
        # Bug: interceptor or interpreter swallows `Err(ActorError)` as `Behaviors::same()`.
        Mutant(
            "receive_err_swallowed_as_same",
            (("    val propagated = true", "    val propagated = false"),),
            runs=("receiveErrThenPostStopOkTest",),
        ),
    ),
)
