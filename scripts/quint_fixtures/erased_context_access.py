"Erased context access traces for #1242. Port target for #1226."

from quint_fixtures import Fixture, Mutant

FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/erased_context_access.qnt",
    out="crates/fraktor-testkit-typed/tests/erased_context_access_traces.json",
    runs=("contextAccessTest",),
    fields=("child", "missing", "boundary", "lent", "callback"),
    mutants=(
        Mutant("lost_child", (('child\' = "worker"', 'child\' = ""'),)),
        Mutant("lost_boundary", (("boundary' = true", "boundary' = false"),)),
        Mutant("stub_lends", (("lent' = false", "lent' = true"),)),
        Mutant("skipped_callback", (('callback\' = "empty"', 'callback\' = ""'),)),
    ),
)
