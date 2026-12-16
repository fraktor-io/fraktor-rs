# SPDX-License-Identifier: Apache-2.0
"""Raw Unix installer states for the five child-process runs (#593)."""

from quint_fixtures import Fixture

FIXTURE = Fixture(
    spec="crates/fraktor-actor-adaptor-std/specs/unix_shutdown_installer.qnt",
    out="crates/fraktor-actor-adaptor-std/tests/unix_shutdown_installer_traces.json",
    runs=(
        "retryAndHandBackTest",
        "replaceBothTest",
        "noRetryTest",
        "restoreUntouchedTest",
        "noGuardTest",
    ),
    fields=("s",),
)
