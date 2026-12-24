# SPDX-License-Identifier: Apache-2.0
"""The link controls of A2 (#931 S10, docs/design/issue-931-s10-proposals.md
補足6 and 補足7, option (a) as the owner approved it): the scenarios under
deadline/ and real-kernel/, and how their binaries' lines are read
(check.py)."""

from __future__ import annotations

import subprocess

from link_common import (
    DUPLICATE,
    EXE,
    HERE,
    MISSING,
    NO_NM,
    PORT_MANIFEST,
    WINDOWS,
    Scenario,
    count_definitions,
    deadline_symbol_for,
    read_observations,
    short,
    symbol_for,
)

# The message of the port's `deadline_timer` when the host and the timer come
# from two invocations of `define_execution_host!`.
PROVIDER_MISMATCH_WORDS = "come from different invocations of `define_execution_host!`"


# How a deadline scenario's binary ran: the host it resolved, then what the
# ask with a deadline came to.
WITH_DEADLINES = "with_deadlines"


HOST_ONLY = "host_only"


OLD_HOST = "old"


FIRED = "deadline fired"


SILENT = "deadline silent"


MARKER_PANIC = "marker mismatch panic"


def selected(host: str, result: str | None = None) -> str:
    """The outcome of a deadline binary: the host selected, and the result."""
    return f"{host} selected" if result is None else f"{host} selected, {result}"


# Control (ii): the host of `define_execution_host!(HostB, deadlines)` is
# selected and the ask succeeds, or the host of `define_execution_host!(HostA)`
# is selected and the marker check panics. Anything else, above all host A
# selected without the panic, is a failure.
B_SELECTED_OK = selected(WITH_DEADLINES, FIRED)


A_SELECTED_PANIC = selected(HOST_ONLY, MARKER_PANIC)


# The marker probe: two identical marker statics kept apart, or folded, and
# the positive control, two identical functions.
MARKERS_DISTINCT = "markers distinct"


MARKERS_FOLDED = "markers folded"


def probe_outcome(stdout: str) -> str | None:
    """What the marker probe printed: the markers, then the control."""
    seen = read_observations(stdout).get("probe", {})
    if "markers" not in seen or "functions" not in seen:
        return None
    return f"markers {seen['markers']}, functions {seen['functions']}"


def deadline_scenarios() -> list[Scenario]:
    """The link controls of A2 under option (a), the real port, with the
    fixture kernel (deadline/) and the real kernel crate (real-kernel/), and
    the marker probe."""
    common = {"workspace": "deadline", "package": "deadline-user", "kind": "deadline"}
    listed = [
        Scenario(
            "deadline: marker probe, two `static PROVIDER: u8 = 0` of two crates",
            (),
            ("marker_probe",),
            f"{MARKERS_DISTINCT}, functions folded",
            recorded_only=True,
            workspace="deadline",
            package="deadline-user",
            kind="probe",
        )
    ]
    text = PORT_MANIFEST.read_text()
    host = symbol_for(text)
    deadline = deadline_symbol_for(text)
    own = (host, deadline)
    # Option (a), the real port; the rows keep the name they were measured under.
    name = "deadline (a)"
    mixed = {"allowed": (A_SELECTED_PANIC, DUPLICATE), "symbols": own, **common}
    listed += [
        Scenario(
            f"{name}: host with deadlines, ask",
            ("with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            symbols=own,
            **common,
        ),
        Scenario(
            f"{name}: host only, no blocking-api",
            ("host-only",),
            ("no_ask",),
            selected(HOST_ONLY),
            symbols=own,
            **common,
        ),
        Scenario(
            f"{name}: control (i) deadline symbol missing",
            ("host-only", "blocking-api"),
            ("ask",),
            MISSING,
            symbols=(deadline,),
            **common,
        ),
        Scenario(
            f"{name}: control (ii) host-only and deadline macros mixed",
            ("host-only", "with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            **mixed,
        ),
        Scenario(
            f"{name}: control (ii) mixed, host A's object taken first",
            ("host-only-first", "with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            **mixed,
        ),
        Scenario(
            f"{name}: control (ii) mixed, host A defined in the binary",
            ("host-only-in-binary", "with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            **mixed,
        ),
        # The user's own host and timer in the binary next to the bundle's
        # (#953): one marker on both symbols, so recorded only.
        Scenario(
            f"{name}: user's own host with deadlines in the binary, and host with deadlines (#953)",
            ("own-with-deadlines-in-binary", "with-deadlines", "blocking-api"),
            ("ask",),
            DUPLICATE,
            recorded_only=True,
            symbols=own,
            **common,
        ),
    ]
    return listed + _deadline_compat_scenarios(name, host, deadline, common) + real_kernel_scenarios(host, deadline)


def _deadline_compat_scenarios(name: str, host: str, deadline: str, common: dict[str, str]) -> list[Scenario]:
    own = (host, deadline)
    listed = [
        Scenario(
            f"{name}: control (iii) blocking-api on, ask never called",
            ("host-only", "blocking-api"),
            ("no_ask",),
            MISSING,
            symbols=(deadline,),
            **common,
        ),
        Scenario(
            f"{name}: old host (v0_0_0, before A2) and host with deadlines",
            ("old-host", "with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            symbols=own,
            **common,
        ),
        Scenario(
            f"{name}: old host's object taken first, and host with deadlines",
            ("old-host-first", "with-deadlines", "blocking-api"),
            ("ask",),
            B_SELECTED_OK,
            symbols=own,
            **common,
        ),
        Scenario(
            f"{name}: old host alone, new kernel, no ask",
            ("old-host",),
            ("no_ask",),
            MISSING,
            symbols=(host,),
            **common,
        ),
        Scenario(
            f"{name}: port version mismatch (host with deadlines on port 0.99.0)",
            ("with-deadlines-on-port-v0-99-0", "blocking-api"),
            ("ask",),
            MISSING,
            symbols=own,
            **common,
        ),
    ]
    # The mechanisms of control (iii) not chosen, each in place of the
    # system start's call of `deadline_timer`: recorded only.
    for knob, what in (
        ("start-reference-none", "no reference at the start"),
        ("start-reference-used-static", "a #[used] static holding the accessor"),
        ("start-reference-address", "the accessor's address through black_box"),
    ):
        listed.append(
            Scenario(
                f"{name}: control (iii) mechanism not chosen: {what}",
                ("host-only", "blocking-api", knob),
                ("no_ask",),
                MISSING,
                recorded_only=True,
                symbols=(deadline,),
                **common,
            )
        )
    return listed


def real_kernel_scenarios(host: str, deadline: str) -> list[Scenario]:
    """Real kernel crate (real-kernel/) with blocking-api enabled and no ask.
    Since #2475 moved ask deadlines onto the asked system's scheduler, the real
    kernel no longer references the linked deadline timer symbol, so both a
    host-only registration (`define_execution_host!(Host)`) and a paired
    registration (`define_execution_host!(Host, deadlines)`) link and start a
    system cleanly."""
    common = {"workspace": "real-kernel", "package": "real-kernel-user", "kind": "deadline"}
    return [
        Scenario(
            "real kernel: blocking-api, host only, no ask",
            (),
            ("start",),
            selected(HOST_ONLY),
            symbols=(host,),
            **common,
        ),
        Scenario(
            "real kernel: blocking-api, host with deadlines, no ask",
            ("deadlines",),
            ("start",),
            selected(WITH_DEADLINES),
            symbols=(host, deadline),
            **common,
        ),
    ]


def deadline_outcome(returncode: int, stdout: str, stderr: str) -> str:
    """What a deadline binary came to: the host it resolved, and for an ask,
    whether the deadline fired or the marker check panicked."""
    seen = read_observations(stdout).get("ask", {})
    host = seen.get("host", "no host")
    if returncode != 0:
        return selected(host, MARKER_PANIC if PROVIDER_MISMATCH_WORDS in stderr else f"exit {returncode}")
    deadline = seen.get("deadline")
    if deadline is None:
        return selected(host)
    return selected(host, FIRED if deadline == "fired" else SILENT)


def run_deadline_binaries(scenario: Scenario, profile: str) -> tuple[str, str]:
    """Runs each binary of a deadline scenario, and returns what it came to
    and the definitions `nm` lists of each symbol."""
    outcomes, details = [], []
    for binary in scenario.bins:
        path = HERE / scenario.workspace / "target" / profile / (binary + EXE)
        ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
        outcomes.append(deadline_outcome(ran.returncode, ran.stdout, ran.stderr))
        if WINDOWS:
            details.append(f"{binary}: {NO_NM}")
        else:
            listing = subprocess.run(["nm", str(path)], capture_output=True, text=True, check=True).stdout
            counts = ", ".join(f"{short(symbol)} {count_definitions(listing, symbol)}" for symbol in scenario.symbols)
            details.append(f"{binary}: nm {counts}")
        if ran.returncode != 0:
            lines = ran.stderr.strip().splitlines()
            message = next((line for line in lines if PROVIDER_MISMATCH_WORDS in line), lines[-1] if lines else "")
            details.append(message[-200:])
    return " and ".join(outcomes), "; ".join(details)


def run_probe(scenario: Scenario, profile: str) -> tuple[str, str]:
    """Runs the marker probe, and returns whether the two markers kept apart."""
    path = HERE / scenario.workspace / "target" / profile / (scenario.bins[0] + EXE)
    ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
    outcome = probe_outcome(ran.stdout)
    if ran.returncode != 0 or outcome is None:
        return f"exit {ran.returncode}", ran.stderr.strip()[-200:]
    # Folded functions show that identical code folding was in effect, so
    # distinct markers then mean it kept them apart; with the functions apart
    # too, the probe says nothing about the markers.
    meaning = "folding in effect" if "functions folded" in outcome else "folding not in effect: markers not measured"
    return outcome, f"{scenario.bins[0]}: {meaning}"
