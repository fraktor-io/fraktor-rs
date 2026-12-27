# SPDX-License-Identifier: Apache-2.0
"""What every scenario of the execution host link check shares: the paths,
the outcomes, the scenario itself, the symbols' names, and how a build and a
binary's lines are read (check.py)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent


# The source that declares the symbols of the real port.
PORT_SOURCE = HERE.parents[1] / "crates" / "actor" / "port" / "src" / "execution_host.rs"


# The host symbol under the port's ABI tag, with an optional ending.
ABI_SYMBOL = re.compile(r"__fraktor_actor_port_execution_host_abi_v[1-9][0-9]*(?:_[a-z][a-z_]*)?")


THUMB = "thumbv7em-none-eabihf"


PROFILES = ("debug", "release")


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
    # "host": the binaries print what the host did (user/src/observe.rs).
    # "start": the binary prints the system it started (real-kernel/).
    kind: str = "host"


def symbol_for(port_source: str) -> str:
    """The name the port of this source gives the host symbol. It carries the
    port's ABI tag, `abi_v<number>`, and never the version of the crate (#3295),
    and the declaration and the definition agree on it."""
    names = {}
    for attribute in ("link_name", "export_name"):
        found = re.findall(rf'#\[{attribute} = "(__fraktor_actor_port_execution_host_[^"]*)"\]', port_source)
        if len(found) != 1:
            raise SystemExit(f"the port's source gives the host symbol {len(found)} names by {attribute}, not one")
        names[attribute] = found[0]
    symbol = names["link_name"]
    if not ABI_SYMBOL.fullmatch(symbol):
        raise SystemExit(f"the host symbol {symbol} carries no ABI tag abi_v<number>")
    if names["export_name"] != symbol:
        raise SystemExit(f"the port declares {symbol} and defines {names['export_name']}")
    return symbol


def read_build(returncode: int, output: str, symbol: str) -> str:
    """What a build came to, from cargo's exit code and output. A link error
    counts only when it names `symbol`."""
    if returncode == 0:
        return LINKED
    if "links to the native library" in output and f"`{LINKS_VALUE}`" in output:
        return LINKS_CONFLICT
    if not re.search(r"error: linking with `[^`]+` failed", output):
        return BUILD_FAILED
    if symbol not in output:
        return LINK_FAILED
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
    return "ok" if observed == scenario.expect else "unexpected"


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
