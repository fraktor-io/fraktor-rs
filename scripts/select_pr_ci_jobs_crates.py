# SPDX-License-Identifier: Apache-2.0
"""The crates that no tool of a heavy CI job builds, for PATH_RULES of select_pr_ci_jobs.py.

select_pr_ci_jobs_closure_test.py reads from the manifests what the tools depend on and fails when one
reaches such a crate. Each crate is named in full, so a new one runs every heavy job until it is added.
"""

from __future__ import annotations

INDEPENDENT_CRATES: tuple[str, ...] = tuple(
    f"crates/fraktor-{name}/*"
    for name in """
    stream-testkit stream-typed-kernel testkit testkit-typed
    persistence persistence-adaptor-std persistence-adaptor-tokio persistence-domain persistence-kernel
    persistence-port persistence-query persistence-tck persistence-testkit persistence-typed
    persistence-typed-domain persistence-typed-kernel
    remote remote-adaptor-std remote-adaptor-tokio remote-domain remote-kernel remote-port remote-testkit
    cluster-domain cluster-sharding-domain
    """.split()
)
