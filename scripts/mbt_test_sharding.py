#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Deterministic sharding helpers for scripts/mbt_test_selection.py."""

from __future__ import annotations

LIBTEST_VALUE_OPTIONS = {"--logfile", "--test-threads", "--skip", "--color", "--format", "-Z", "--shuffle-seed"}


def parse_shard(spec: str) -> tuple[int, int]:
    parts = spec.split("/")
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        raise ValueError(f"invalid shard `{spec}`; expected K/N with 1 <= K <= N")
    shard, shards = int(parts[0]), int(parts[1])
    if shards < 1 or not 1 <= shard <= shards:
        raise ValueError(f"invalid shard `{spec}`; expected K/N with 1 <= K <= N")
    return shard, shards


def shard_items(items: list[str], shard: tuple[int, int]) -> list[str]:
    current, total = shard
    return [item for index, item in enumerate(sorted(items)) if (index % total) + 1 == current]


def parse_unit_owners(values: list[str] | None) -> dict[str, int]:
    owners: dict[str, int] = {}
    for raw in values or ():
        unit, sep, shard_text = raw.partition("=")
        if not sep or not unit or not shard_text.isdigit() or int(shard_text) < 1:
            raise ValueError(f"invalid --unit-owner `{raw}`; expected UNIT=SHARD")
        owners[unit] = int(shard_text)
    return owners


def owned_by_shard(replay, lists: list[dict], shard: tuple[int, int], unit_owners: dict[str, int]) -> bool:
    current, total = shard
    for record in lists:
        if record["step"] != replay.step:
            continue
        for binary in record["binaries"]:
            if replay.builds(binary) and "shard_pool" in binary:
                pool = binary["shard_pool"]
                if replay.test not in pool:
                    return True
                return (pool.index(replay.test) % total) + 1 == current
    unit_key = replay.package or replay.manifest or ""
    return unit_owners.get(unit_key, 1) == current


def shard_context(lists: list[dict]) -> tuple[tuple[int, int] | None, dict[str, int]]:
    """Extract `(shard, unit_owners)` recorded by sharded `run` invocations in `lists`."""
    shard: tuple[int, int] | None = None
    owners: dict[str, int] = {}
    for record in lists:
        raw_owners = record.get("unit_owners")
        if isinstance(raw_owners, dict):
            owners.update({str(k): int(v) for k, v in raw_owners.items()})
        if shard is None and isinstance(record.get("shard"), list) and len(record["shard"]) == 2:
            shard = (int(record["shard"][0]), int(record["shard"][1]))
        if shard is None:
            for binary in record.get("binaries", ()):
                if isinstance(binary.get("shard"), list) and len(binary["shard"]) == 2:
                    shard = (int(binary["shard"][0]), int(binary["shard"][1]))
                    break
    return shard, owners


def strip_test_name(cargo_args: list[str], value_options: set[str]) -> list[str]:
    """Return `cargo_args` without Cargo's positional TESTNAME argument."""
    kept, removed = [], False
    arguments = iter(cargo_args)
    for argument in arguments:
        if argument in value_options:
            kept.append(argument)
            value = next(arguments, None)
            if value is not None:
                kept.append(value)
        elif not removed and not argument.startswith("-"):
            removed = True
        else:
            kept.append(argument)
    return kept


def strip_libtest_filters(libtest_args: list[str]) -> list[str]:
    """Return `libtest_args` without positional filters or `--exact`, preserving option values."""
    kept: list[str] = []
    arguments = iter(libtest_args)
    for argument in arguments:
        if argument == "--":
            break
        if argument == "--exact":
            continue
        if argument in LIBTEST_VALUE_OPTIONS:
            kept.append(argument)
            value = next(arguments, None)
            if value is not None:
                kept.append(value)
        elif argument.startswith("-"):
            kept.append(argument)
    return kept


def sharded_command(cargo_args: list[str], libtest_args: list[str], selected: list[str], value_options: set[str]):
    flags = strip_libtest_filters(libtest_args)
    return ["cargo", "test", *strip_test_name(cargo_args, value_options), "--", *flags, "--exact", *selected]
