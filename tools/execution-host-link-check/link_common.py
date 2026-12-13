# SPDX-License-Identifier: Apache-2.0
"""What every scenario of the execution host link check shares: the paths,
the outcomes, the scenario itself, the symbols' names, and how a build and a
binary's lines are read (check.py)."""

from __future__ import annotations

import platform
import re
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent


PORT_MANIFEST = HERE.parents[1] / "crates" / "fraktor-actor-port" / "Cargo.toml"


# Another version of the port, for the version mismatch.
OTHER_PORT_MANIFEST = HERE / "port-v0-99-0" / "Cargo.toml"


THUMB = "thumbv7em-none-eabihf"


PROFILES = ("debug", "release")


WINDOWS = platform.system() == "Windows"


EXE = ".exe" if WINDOWS else ""


NO_NM = "nm skipped on Windows"


# What a build came to.
LINKED = "linked"


MISSING = "missing symbol"


DUPLICATE = "duplicate symbol"


LINK_FAILED = "link failed without naming the symbol"


LINKS_CONFLICT = "links conflict"


BUILD_FAILED = "failed before linking"


# The `links` value of the single-definer bundle (single-definer/bundle).
LINKS_VALUE = "fraktor_actor_execution_host"


# lld, GNU ld, ld64, and MSVC's link.exe (LNK2019, LNK2005).
MISSING_WORDS = re.compile(r"undefined symbol|undefined reference|Undefined symbols|unresolved external symbol")


DUPLICATE_WORDS = re.compile(r"duplicate symbol|multiple definition|already defined in")


@dataclass(frozen=True)
class Scenario:
    name: str
    features: tuple[str, ...]
    bins: tuple[str, ...]
    # The host every system of the binaries runs on, or for a scenario that
    # must not link, MISSING or DUPLICATE. LINKED alone is for a target the
    # host cannot run.
    expect: str
    default_features: bool = True
    target: str | None = None
    workspace: str = "."
    package: str = "link-check-user"
    locked: bool = True
    # Measured and shown, but never a failure: a result that is a known
    # constraint rather than a property of the design (#999).
    recorded_only: bool = False
    # Other outcomes that are also expected (control (ii)).
    allowed: tuple[str, ...] = ()
    # The symbols a link error must name, and whose definitions `nm` counts.
    # Empty means the host symbol of the real port.
    symbols: tuple[str, ...] = ()
    # Symbols a link error must not name: a scenario that expects one symbol
    # missing fails when another is missing too.
    present: tuple[str, ...] = ()
    # "host": the binaries print what the host did (user/src/observe.rs).
    # "deadline": they print the host they resolved and what an ask with a
    # deadline came to (deadline/user, real-kernel/). "probe": the marker probe.
    kind: str = "host"


def port_version(port_manifest: str) -> str:
    """The version of the port of this manifest, as the symbols carry it."""
    version = re.search(r'^version\s*=\s*"([^"]+)"', port_manifest, re.MULTILINE)
    if version is None:
        raise SystemExit("the port's Cargo.toml names no version")
    return version.group(1).replace(".", "_")


def symbol_for(port_manifest: str) -> str:
    """The name the port of this manifest gives the host symbol."""
    return "__fraktor_actor_port_execution_host_v" + port_version(port_manifest)


def deadline_symbol_for(port_manifest: str) -> str:
    """The name the port of this manifest gives the deadline timer symbol."""
    return "__fraktor_actor_port_deadline_timer_v" + port_version(port_manifest)


def read_build(returncode: int, output: str, symbols: str | tuple[str, ...], present: tuple[str, ...] = ()) -> str:
    """What a build came to, from cargo's exit code and output. A link error
    counts only when it names one of `symbols`, and none of `present`."""
    if isinstance(symbols, str):
        symbols = (symbols,)
    if returncode == 0:
        return LINKED
    if "links to the native library" in output and f"`{LINKS_VALUE}`" in output:
        return LINKS_CONFLICT
    if not re.search(r"error: linking with `[^`]+` failed", output):
        return BUILD_FAILED
    named = [line for line in output.splitlines() if any(symbol in line for symbol in symbols)]
    if not named:
        return LINK_FAILED
    also = [symbol for symbol in present if symbol in output]
    if also:
        return f"{LINK_FAILED}: also names {', '.join(short(symbol) for symbol in also)}"
    if MISSING_WORDS.search(output):
        return MISSING
    if DUPLICATE_WORDS.search(output):
        return DUPLICATE
    return LINK_FAILED


def read_observations(stdout: str) -> dict[str, dict[str, str]]:
    """The `label.key=value` lines of a binary, by label."""
    observed: dict[str, dict[str, str]] = {}
    for line in stdout.splitlines():
        head, _, value = line.partition("=")
        label, _, key = head.partition(".")
        if key:
            observed.setdefault(label, {})[key] = value
    return observed


def count_definitions(nm_listing: str, symbol: str) -> int:
    """How many symbols of an `nm` listing define `symbol`."""
    count = 0
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) == 3 and fields[1] in "TtDdRrSs" and fields[2] in (symbol, "_" + symbol):
            count += 1
    return count


def verdict(scenario: Scenario, observed: str) -> str:
    if scenario.recorded_only:
        return "recorded"
    return "ok" if observed == scenario.expect or observed in scenario.allowed else "unexpected"


def cargo_build(scenario: Scenario, profile: str) -> list[str]:
    command = ["cargo", "build", "-p", scenario.package]
    if scenario.locked:
        command.append("--locked")
    if profile == "release":
        command.append("--release")
    if scenario.target:
        command += ["--target", scenario.target]
    if not scenario.default_features:
        command.append("--no-default-features")
    if scenario.features:
        command += ["--features", ",".join(scenario.features)]
    for binary in scenario.bins:
        command += ["--bin", binary]
    return command


def short(symbol: str) -> str:
    """The part of a symbol's name that tells it from the others."""
    return symbol.removeprefix("__fraktor_actor_port_")
