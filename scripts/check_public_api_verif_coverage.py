#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare the Rust public API inventory with the verification ledger (#2305)."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tomllib
from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from public_api_verif_evidence import AXES, Evidence
from quint_lean_inventory import EMPTY_REASONS

ROOT = Path(__file__).resolve().parent.parent
LEDGER = "docs/verification/public-api-coverage.tsv"
PROFILES = "docs/verification/public-api-evidence.json"
BASELINE = "docs/verification/public-api-baseline.sha256"
BASELINE_SNAPSHOT_HASH = "60576e7cf5c95bcb0b996975647febf7c7fbeff3ea6c44de2ae5a5159fade1d8"
EXCLUSIONS = {"baseline-gap", "pure-dto-accessor", "reexport-facade", "test-harness"}
TESTKITS = ("fraktor_testkit::", "fraktor_testkit_typed::", "fraktor_stream_testkit::")
PROFILE_ID = re.compile(r"[a-z][a-z0-9-]*")


@dataclass(frozen=True)
class Profile:
    axes: dict[str, list[str]]
    exclusion: str | None
    priority: int | None = None


def collect_inventory(root: Path) -> dict[str, list[tuple[str, int]]]:
    """Read the current working tree, including newly added modules."""
    crates = []
    for manifest in sorted(root.glob("crates/*/Cargo.toml")):
        library = tomllib.loads(manifest.read_text(encoding="utf-8")).get("lib", {})
        crate = manifest.parent.relative_to(root)
        if library.get("path", "src/lib.rs") != "src/lib.rs" or "name" in library:
            raise ValueError(f"{manifest}: add custom library root support to pub_api_list")
        if not (root / crate / "src/lib.rs").is_file():
            raise ValueError(f"{crate}/src/lib.rs: missing library root")
        crates.append(str(crate))
    if not crates:
        raise ValueError("no crate library roots found under crates/")
    command = [
        "cargo",
        "run",
        "--quiet",
        "--locked",
        "--manifest-path",
        str(ROOT / "tools/syn-check/Cargo.toml"),
        "--bin",
        "pub_api_list",
        "--",
        "--locations",
        *crates,
    ]
    result = subprocess.run(command, cwd=root, check=False, capture_output=True, text=True)
    if result.returncode:
        raise ValueError(f"pub_api_list failed with exit {result.returncode}:\n{result.stderr.strip()}")
    by_crate = json.loads(result.stdout)
    inventory = {}
    for items in by_crate.values():
        for api, locations in items.items():
            inventory.setdefault(api, []).extend(locations)
    return inventory


def load_ledger(root: Path) -> dict[str, tuple[int, str]]:
    lines = (root / LEDGER).read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != "api\tprofile":
        raise ValueError(f"{LEDGER}: expected header 'api<TAB>profile'")
    entries = {}
    for number, line in enumerate(lines[1:], 2):
        api, delim, profile = line.partition("\t")
        if not api.startswith("pub ") or not delim or not PROFILE_ID.fullmatch(profile):
            raise ValueError(f"{LEDGER}:{number}: expected API line and profile ID separated by a tab")
        if entries and api <= next(reversed(entries)):
            raise ValueError(f"{LEDGER}:{number}: duplicate or out-of-order API line `{api}`")
        entries[api] = (number, profile)
    return entries


def unique_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key `{key}`")
        result[key] = value
    return result


def meaningful(text: object) -> bool:
    return isinstance(text, str) and text.strip() not in EMPTY_REASONS


def parse_exclusion(data: dict) -> Profile:
    exclusion = data["exclude"]
    if not isinstance(exclusion, str) or (
        exclusion not in EXCLUSIONS and not re.fullmatch(r"pending-issue:#[1-9][0-9]*", exclusion)
    ):
        raise ValueError(f"unknown exclusion `{exclusion}`")
    if not meaningful(data.get("reason")):
        raise ValueError("exclusion requires a non-empty reason")
    if exclusion == "baseline-gap":
        priority = data.get("priority")
        if set(data) != {"exclude", "reason", "priority"} or type(priority) is not int or priority not in (1, 2, 3):
            raise ValueError("baseline-gap requires priority 1, 2, or 3")
        return Profile({}, exclusion, priority)
    if set(data) != {"exclude", "reason"}:
        raise ValueError("an exclusion must contain only exclude and reason")
    return Profile({}, exclusion)


def parse_profile(data: object) -> Profile:
    if not isinstance(data, dict):
        raise ValueError("expected a profile object")
    if "exclude" in data:
        return parse_exclusion(data)
    axes = {axis: data[axis] for axis in AXES if axis in data}
    if not axes or set(data) != {"scope", *axes} or not meaningful(data.get("scope")):
        raise ValueError("expected at least one verification axis and a non-empty scope")
    for axis, refs in axes.items():
        if not isinstance(refs, list) or not refs or not all(isinstance(ref, str) and ref.strip() for ref in refs):
            raise ValueError(f"{axis} requires a non-empty list of references")
        if len(refs) != len(set(refs)):
            raise ValueError(f"{axis} contains duplicate references")
    return Profile(axes, None)


def load_profiles(root: Path, errors: list[str]) -> dict[str, Profile]:
    data = json.loads((root / PROFILES).read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if not isinstance(data, dict):
        raise ValueError(f"{PROFILES}: expected an object with profile IDs")
    profiles = {}
    for name, entry in sorted(data.items()):
        try:
            if not PROFILE_ID.fullmatch(name):
                raise ValueError("invalid profile ID")
            profiles[name] = parse_profile(entry)
        except ValueError as error:
            errors.append(f"[INVALID_PROFILE] {PROFILES}: {name}: {error}")
    return profiles


def check_exclusion(api: str, profile: Profile, legacy: set[str]) -> str | None:
    match profile.exclusion:
        case "baseline-gap":
            if sha256(api.encode("utf-8")).hexdigest() not in legacy:
                return "baseline-gap is reserved for the initial inventory. Add verification or a justified exclusion"
        case "reexport-facade":
            if not api.startswith(("pub mod ", "pub use ")):
                return "reexport-facade requires a namespace or a re-export declaration"
        case "test-harness":
            if not any(f" {crate}" in api.split("(", 1)[0] for crate in TESTKITS):
                return "test-harness requires an API from a testkit crate"
    return None


def load_baseline(root: Path) -> set[str]:
    raw = (root / BASELINE).read_bytes()
    if raw and sha256(raw).hexdigest() != BASELINE_SNAPSHOT_HASH:
        raise ValueError(f"{BASELINE}: initial gap snapshot changed. Restore the snapshot and update {LEDGER}.")
    return set(raw.decode("ascii").splitlines())


def check_entries(root: Path, inventory: dict, rows: dict, profiles: dict, errors: list[str]) -> Counter:
    counts = Counter()
    for api in sorted(inventory.keys() - rows.keys()):
        locations = ", ".join(f"{path}:{line}" for path, line in inventory[api])
        errors.append(f"[UNREGISTERED_API] {locations}: `{api}`. Add this API and a profile ID to {LEDGER}.")
    for api in sorted(rows.keys() - inventory.keys()):
        errors.append(f"[STALE_API] {LEDGER}:{rows[api][0]}: `{api}` no longer exists. Remove or update this row.")

    legacy = load_baseline(root)
    for api in sorted(inventory.keys() & rows.keys()):
        line, name = rows[api]
        profile = profiles.get(name)
        if profile is None:
            errors.append(f"[UNKNOWN_PROFILE] {LEDGER}:{line}: `{api}` requires profile `{name}` in {PROFILES}.")
        elif problem := check_exclusion(api, profile, legacy):
            errors.append(f"[INVALID_EXCLUSION] {LEDGER}:{line}: `{api}` ({profile.exclusion}): {problem}.")
        elif profile.axes:
            counts["verified"] += 1
            counts.update(profile.axes.keys())
        else:
            counts[profile.exclusion] += 1
            if profile.priority:
                counts[f"priority-{profile.priority}"] += 1
    return counts


def check_evidence(root: Path, rows: dict, profiles: dict, errors: list[str]) -> None:
    evidence = Evidence(root)
    used = {profile for _, profile in rows.values()}
    for name in sorted(profiles.keys() - used):
        errors.append(f"[UNUSED_PROFILE] {PROFILES}: remove profile `{name}` or link it from {LEDGER}.")
    for name in sorted(used & profiles.keys()):
        for axis, refs in profiles[name].axes.items():
            for ref in refs:
                try:
                    evidence.check(axis, ref)
                except (OSError, ValueError) as error:
                    errors.append(f"[BROKEN_EVIDENCE] {PROFILES}: {name}: {axis} `{ref}`: {error}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="repository to check")
    parser.add_argument("--inventory", action="store_true", help="print AST inventory and definition locations as JSON")
    args = parser.parse_args()
    root = args.root.resolve()
    errors = []
    try:
        inventory = collect_inventory(root)
        if args.inventory:
            print(json.dumps(inventory, sort_keys=True, indent=2))
            return 0
        rows = load_ledger(root)
        profiles = load_profiles(root, errors)
        counts = check_entries(root, inventory, rows, profiles, errors)
        check_evidence(root, rows, profiles, errors)
    except (OSError, ValueError) as error:
        print(f"public API coverage: {error}", file=sys.stderr)
        return 1
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        print(f"public API coverage: {len(errors)} violation(s)", file=sys.stderr)
        return 1
    summary = ", ".join(f"{axis}={counts[axis]}" for axis in AXES)
    print(
        f"public API coverage: {len(inventory)} API entries, {counts['verified']} with evidence ({summary}), 0 violations"
    )
    print("  " + ", ".join(f"{key}={value}" for key, value in sorted(counts.items()) if key not in {*AXES, "verified"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
