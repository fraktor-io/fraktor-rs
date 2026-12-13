# SPDX-License-Identifier: Apache-2.0
"""What `nm` shows of the objects a deadline scenario links: which rlib
refers to the deadline symbol, and which object defines what (check.py). Not
run on Windows, which has no `nm`."""

from __future__ import annotations

import json
import re
import subprocess

from link_common import HERE, NO_NM, WINDOWS, Scenario, cargo_build, short

# The libraries whose objects a deadline scenario inspects with `nm`.
INSPECTED_LIBRARIES = (
    "deadline-kernel",
    "fraktor-actor-kernel",
    "fraktor-actor-port",
    "deadline-host-only",
    "deadline-old-host",
)


def built_libraries(scenario: Scenario, profile: str) -> dict[str, str]:
    """The rlib each inspected package of the scenario's build produced, by
    package name. It asks cargo again, for the build it just made, since the
    intermediate artifacts may live outside `target`."""
    command = cargo_build(scenario, profile) + ["--message-format=json"]
    built = subprocess.run(command, cwd=HERE / scenario.workspace, capture_output=True, text=True, check=False)
    return rlibs_of(built.stdout)


def rlibs_of(messages: str) -> dict[str, str]:
    """The rlibs of the inspected packages among cargo's JSON messages. Two
    packages of one name (two versions of the port) are told apart by the
    version in the package id."""
    rlibs = {}
    for line in messages.splitlines():
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact":
            continue
        name = message["target"]["name"].replace("_", "-")
        if name not in INSPECTED_LIBRARIES:
            continue
        version = re.search(r"[@#](\d+\.\d+\.\d+)", message.get("package_id", ""))
        for filename in message.get("filenames", []):
            if filename.endswith(".rlib"):
                rlibs[f"{name} {version.group(1) if version else '?'}"] = filename
    return rlibs


def undefined_in(nm_listing: str, symbol: str) -> bool:
    """Whether an `nm -u` listing names `symbol` as undefined."""
    return any(line.split()[-1] in (symbol, "_" + symbol) for line in nm_listing.splitlines() if line.split())


def object_defining(nm_listing: str, symbol: str) -> str | None:
    """The member of an archive that defines `symbol`, from an `nm -A`
    listing: `archive(member): address type name` on macOS,
    `archive:member:address type name` with GNU nm."""
    return member_listing(nm_listing, symbol, "TtDdRrSs")


def object_referring(nm_listing: str, symbol: str) -> str | None:
    """The member of an archive that refers to `symbol` without defining it,
    from an `nm -A` listing."""
    return member_listing(nm_listing, symbol, "U")


def member_listing(nm_listing: str, symbol: str, types: str) -> str | None:
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[-1] in (symbol, "_" + symbol) and fields[-2] in types:
            head = fields[0].rstrip(":")
            if "(" in head:
                return head[head.index("(") + 1 : head.rindex(")")]
            parts = head.split(":")
            return parts[1] if len(parts) > 1 else head
    return None


def inspect_objects(scenario: Scenario, profile: str) -> str:
    """Which inspected rlibs hold an undefined reference to the deadline
    symbol (control (iii)), and for a scenario that takes a host's object
    first, whether that host's `pull_first` shares the host symbol's object."""
    if WINDOWS:
        return NO_NM
    deadline = next((symbol for symbol in scenario.symbols if "deadline" in symbol), None)
    host = next((symbol for symbol in scenario.symbols if "execution_host_v" in symbol), None)
    notes = []
    for package, rlib in sorted(built_libraries(scenario, profile).items()):
        if deadline:
            listing = subprocess.run(["nm", "-u", rlib], capture_output=True, text=True, check=False).stdout
            if undefined_in(listing, deadline):
                note = f"{package} refers to {short(deadline)}"
                if package.startswith("deadline-kernel"):
                    # Whether the object that refers to it is the one the
                    # binary needs for the host (control (iii)).
                    listing = subprocess.run(["nm", "-A", rlib], capture_output=True, text=True, check=False).stdout
                    referring = object_referring(listing, deadline)
                    hosting = [object_defining(listing, name) for name in symbols_named(listing, "execution_context")]
                    if referring and hosting:
                        note += f" from {'the object of' if referring in hosting else 'another object than'} execution_context"
                notes.append(note)
        if "first" in scenario.name and package.split()[0] in ("deadline-host-only", "deadline-old-host"):
            listing = subprocess.run(["nm", "-A", rlib], capture_output=True, text=True, check=False).stdout
            pulled = [object_defining(listing, name) for name in symbols_named(listing, "pull_first")]
            # The old host is written by hand under option (a) too, so its
            # host symbol is always the real port's.
            defined = object_defining(listing, host) or object_defining(listing, OLD_HOST_SYMBOL)
            if pulled and defined:
                notes.append(
                    f"{package}: pull_first {'shares' if defined in pulled else 'does not share'} the host symbol's object"
                )
    return "; ".join(notes) if notes else "no inspected rlib refers to the deadline symbol"


# The name the host of a bundle built before A2 defines.
OLD_HOST_SYMBOL = "__fraktor_actor_port_execution_host_v0_0_0"


def symbols_named(nm_listing: str, part: str) -> list[str]:
    """The defined symbols of an `nm -A` listing whose names contain `part`."""
    found = []
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) >= 3 and part in fields[-1] and fields[-2] in "Tt":
            found.append(fields[-1])
    return found
