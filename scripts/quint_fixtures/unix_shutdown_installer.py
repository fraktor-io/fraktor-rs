# SPDX-License-Identifier: Apache-2.0
"""Raw Unix installer states for the five child-process runs (#593)."""

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/actor/adaptor-std/specs/impl/unix_shutdown_installer_impl.qnt",
    out="crates/actor/adaptor-std/tests/unix_shutdown_installer_traces.json",
    runs=("retryAndHandBackTest", "replaceBothTest", "noRetryTest", "restoreUntouchedTest", "noGuardTest"),
    fields=("s",),
)
