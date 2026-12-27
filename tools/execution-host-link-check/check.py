# SPDX-License-Identifier: Apache-2.0
"""Builds each scenario of the execution host link check, and checks that it
links and runs with the expected host, or fails to link naming the symbol.

#931 design §2.8, the second stage of the check of H4 (#946). Every scenario
runs in both profiles before the script exits, and the results go to stdout
and, on GitHub Actions, to the job summary.

The scenario under real-kernel/ builds the real crates/actor/kernel with
blocking-api and a host of its own, and starts a system.

Usage: python3 tools/execution-host-link-check/check.py [--profiles debug,release]
       [--label TEXT] [--also-link-target TRIPLE]

`--also-link-target` links every scenario a second time for another target
of the same system, link only, since the machine cannot run it: on macOS the
Intel runner links aarch64-apple-darwin with the same ld64 (#1974). Each of
those links must come to what the scenario's own link came to, so the
duplicate scenarios of #999 show the same silent choice on both targets.
"""

from __future__ import annotations

import argparse
import os
import platform
import subprocess
import sys
from dataclasses import replace

from link_common import (
    BUILD_FAILED,
    DUPLICATE,
    HERE,
    LINK_FAILED,
    LINKED,
    LINKS_CONFLICT,
    LINKS_VALUE,
    MISSING,
    PORT_MANIFEST,
    PORT_SOURCE,
    PROFILES,
    THUMB,
    Scenario,
    cargo_build,
    count_definitions,
    read_build,
    read_observations,
    symbol_for,
    verdict,
)

# What the binary of real-kernel/ came to.
STARTED = "system started"

# What each host does, as observe.rs prints it.
HOSTS = {
    "std": {"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"},
    "noop": {"caught_panic": "false", "reentry": "Refused", "contexts": "unnamed"},
    "own_host.rs": {"caught_panic": "false", "reentry": "Reused", "contexts": "same"},
}


def scenarios() -> list[Scenario]:
    both = ("example1", "example2")
    listed = []
    for combination, extra in (("std", ()), ("std+tokio", ("fraktor-actor/tokio",))):
        listed += [
            Scenario(f"{combination}", extra, both, "std"),
            Scenario(
                f"{combination}, anchor only", extra + ("fraktor-actor/no-channel-boundary",), ("example1",), "std"
            ),
            Scenario(
                f"{combination}, control: no anchor",
                extra + ("fraktor-actor/no-link-anchor", "fraktor-actor/no-channel-boundary"),
                ("example1",),
                MISSING,
            ),
            Scenario(
                f"{combination}, no anchor, ChannelBoundary kept",
                extra + ("fraktor-actor/no-link-anchor",),
                both,
                "std",
            ),
        ]
    listed += [
        Scenario("no_std", (), ("example1",), "noop", default_features=False),
        Scenario("no_std, thumbv7em", ("embedded",), ("embedded",), LINKED, default_features=False, target=THUMB),
        Scenario(
            "missing: no host", ("fraktor-actor/no-default-host",), ("example1",), MISSING, default_features=False
        ),
        Scenario(
            "missing: no host, thumbv7em",
            ("embedded", "fraktor-actor/no-default-host"),
            ("embedded",),
            MISSING,
            default_features=False,
            target=THUMB,
        ),
        Scenario(
            "duplicate: bundle and adaptor-std",
            ("fraktor-actor/force-default-host",),
            ("example1",),
            DUPLICATE,
            recorded_only=True,
        ),
        Scenario("duplicate: user and adaptor-std", ("own-host",), ("own_host",), DUPLICATE, recorded_only=True),
        Scenario("port version mismatch", ("fraktor-actor/adaptor-on-port-v0-99-0",), ("example1",), MISSING),
    ]
    return listed + single_definer_scenarios() + [real_kernel_scenario()]


def single_definer_scenarios() -> list[Scenario]:
    """The prototype of #999: the bundle alone defines the symbol, and
    declares `links`."""
    both = ("example1", "example2")
    single = {"workspace": "single-definer", "package": "link-check-single-user"}
    indirect = {"workspace": "single-definer", "package": "link-check-indirect-user"}
    return [
        Scenario("single: std", (), both, "std", **single),
        Scenario("single: std+tokio", ("fraktor-actor/tokio",), both, "std", **single),
        Scenario("single: no_std", (), ("example1",), "noop", default_features=False, **single),
        Scenario(
            "single: no_std, thumbv7em",
            ("embedded",),
            ("embedded",),
            LINKED,
            default_features=False,
            target=THUMB,
            **single,
        ),
        Scenario("single: through a library, std", (), ("example1",), "std", **indirect),
        Scenario("single: through a library, no_std", (), ("example1",), "noop", default_features=False, **indirect),
        Scenario(
            "single: no_std asked directly, std through a library",
            (),
            ("example1",),
            "std",
            workspace="single-definer",
            package="link-check-unified-user",
        ),
        Scenario(
            "single: two versions of the bundle",
            (),
            (),
            LINKS_CONFLICT,
            workspace="tests/two-bundles",
            package="link-check-two-bundles",
            locked=False,
        ),
        Scenario(
            "single: user and bundle (#953)", ("own-host",), ("own_host",), DUPLICATE, recorded_only=True, **single
        ),
    ]


def real_kernel_scenario() -> Scenario:
    """The kernel crate the repository ships, with blocking-api, on a host the binary defines."""
    return Scenario(
        "real kernel: blocking-api, own host",
        (),
        ("start",),
        STARTED,
        workspace="real-kernel",
        package="real-kernel-user",
        kind="start",
    )


def host_of(observations: dict[str, str]) -> str | None:
    """The host whose behaviour these are, if any."""
    return next((host for host, behaviour in HOSTS.items() if behaviour == observations), None)


def outcome_of(scenario: Scenario, observations: dict[str, str]) -> str | None:
    """What a binary of the scenario came to, from the lines of one label, if it is known."""
    if scenario.kind == "start":
        return STARTED if observations == {"system": "RealKernel"} else None
    return host_of(observations)


def run_binaries(scenario: Scenario, profile: str, symbol: str) -> tuple[str, str]:
    """Runs each binary, and returns the hosts they ran on and a detail."""
    hosts, details = [], []
    for binary in scenario.bins:
        path = HERE / scenario.workspace / "target" / profile / binary
        ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
        if ran.returncode != 0:
            return "exit " + str(ran.returncode), f"{binary}: {ran.stderr.strip()[-300:]}"
        for label, observations in read_observations(ran.stdout).items():
            hosts.append(outcome_of(scenario, observations) or f"unknown {observations}")
            details.append(f"{binary}/{label}")
        listing = subprocess.run(["nm", str(path)], capture_output=True, text=True, check=True).stdout
        definitions = count_definitions(listing, symbol)
        if definitions != 1:
            return f"{definitions} definitions", f"{binary}: nm lists {definitions} definitions of {symbol}"
    observed = sorted(set(hosts))
    return (observed[0] if len(observed) == 1 else " and ".join(observed)), ", ".join(details)


def check(scenario: Scenario, profile: str, symbol: str) -> tuple[str, str]:
    """What the scenario came to in the profile, and a detail for the table."""
    command = cargo_build(scenario, profile)
    built = subprocess.run(command, cwd=HERE / scenario.workspace, capture_output=True, text=True, check=False)
    output = built.stdout + built.stderr
    outcome = read_build(built.returncode, output, symbol)
    if outcome != LINKED:
        lines = [
            line.strip() for line in output.splitlines() if symbol in line or LINKS_VALUE in line or "error" in line
        ]
        print(f"--- {scenario.name} ({profile}): {' '.join(command)}\n{output}", file=sys.stderr)
        return outcome, " / ".join(lines[:3])
    if scenario.target:
        return LINKED, scenario.target
    return run_binaries(scenario, profile, symbol)


NOT_LINKED = (MISSING, DUPLICATE, LINKS_CONFLICT, LINK_FAILED, BUILD_FAILED)


def link_outcome(observed: str) -> str:
    """What the link came to, from a row's observed value: anything that ran, or ran wrongly, linked.

    A link error can carry a detail after its kind (`link failed without naming
    the symbol: also names ...`), so the kind is matched at the start.
    """
    return observed if observed.startswith(NOT_LINKED) else LINKED


def other_target_verdict(own_observed: str, other_observed: str) -> str:
    """Whether the link for the other target came to what the scenario's own link came to."""
    return "ok" if link_outcome(other_observed) == link_outcome(own_observed) else "unexpected"


def other_target(scenario: Scenario, target: str) -> Scenario:
    """The scenario linked for `target`, link only."""
    return replace(scenario, target=target, kind="host")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--profiles", default=",".join(PROFILES), help="the profiles to build, comma-separated")
    parser.add_argument("--label", default="", help="added to the system's name in each row, e.g. the linker flags")
    parser.add_argument("--also-link-target", help="also link each scenario for this target, link only (#1974)")
    arguments = parser.parse_args()
    profiles = tuple(profile for profile in arguments.profiles.split(",") if profile)
    system = f"{platform.system()} {arguments.label}".strip()
    symbol = symbol_for(PORT_MANIFEST.read_text(), PORT_SOURCE.read_text())
    where = f"{platform.system()} {platform.machine()} {arguments.label}".strip()
    rows = [f"### Execution host link check, {where}", "", f"Symbol: `{symbol}`", ""]
    rows += [f"RUSTFLAGS: `{os.environ.get('RUSTFLAGS', '')}`", ""]
    rows += ["| scenario | os | profile | expected | observed | verdict | detail |", "|:--|:--|:--|:--|:--|:--|:--|"]
    failed = 0
    chosen = scenarios()
    own: dict[tuple[str, str], str] = {}
    for scenario in chosen:
        for profile in profiles:
            observed, detail = check(scenario, profile, symbol)
            own[(scenario.name, profile)] = observed
            result = verdict(scenario, observed)
            failed += result == "unexpected"
            mark = f"**{result}**" if result == "unexpected" else result
            rows.append(
                f"| {scenario.name} | {system} | {profile} | {scenario.expect} | {observed} | {mark} | {detail.replace('|', '/')} |"
            )
    if arguments.also_link_target:
        target = arguments.also_link_target
        for scenario in chosen:
            if scenario.target:
                continue
            for profile in profiles:
                observed, detail = check(other_target(scenario, target), profile, symbol)
                expected = link_outcome(own[(scenario.name, profile)])
                result = other_target_verdict(own[(scenario.name, profile)], observed)
                failed += result == "unexpected"
                mark = f"**{result}**" if result == "unexpected" else result
                rows.append(
                    f"| {scenario.name} | {system} {target} link only | {profile} | {expected} | {observed} | {mark}"
                    f" | {detail.replace('|', '/')} |"
                )
    report = "\n".join(rows) + "\n"
    print(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(report)
    if failed:
        print(f"{failed} results differ from the expected", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
