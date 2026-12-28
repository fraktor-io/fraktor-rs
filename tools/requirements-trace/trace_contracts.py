#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Connect public API evidence profiles to requirements and implementation properties."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator

from trace_model import Finding
from trace_quint import quint_symbols
from trace_rules import Context, is_valid_quint_spec

PROFILES = "docs/verification/public-api-evidence.json"
API_LEDGER = "docs/verification/public-api-coverage.tsv"
STASH_BUFFER_API = "pub fn fraktor_actor_typed_kernel::stash::StashBuffer::"
DIFFERENCE = re.compile(r"docs/pekko-differences/[^/]+\.yaml")


def check_implementation(ctx: Context, contracts: dict, properties: dict) -> Iterator[Finding]:
    for name, row in properties.items():
        if not isinstance(row, dict):
            yield ctx.finding("implementation-property", name, "性質の行が対応表でない")
            continue
        contract = row.get("contract")
        if not isinstance(contract, str) or contract not in contracts:
            yield ctx.finding("implementation-property", name, f"contract {contract!r} が public_contracts に無い")
        if not row.get("rule"):
            yield ctx.finding("implementation-property", name, "rule に内部で守る性質を書く")
        refs = row.get("quint")
        if not isinstance(refs, list) or not refs:
            yield ctx.finding("implementation-property", name, "quint に内部の宣言への参照を書く")
            continue
        for ref in refs:
            path, _, symbol = str(ref).partition("#")
            qnt = ctx.tree.read(path) if is_valid_quint_spec(ctx.tree, path, ctx.crate_dirs) else None
            if qnt is None or symbol not in quint_symbols(qnt, "invariant", "step").definitions:
                yield ctx.finding("implementation-property", name, f"quint の宣言 {ref!r} が無い")


def check_public_contracts(ctx: Context) -> Iterator[Finding]:
    contracts = ctx.domain.links.get("public_contracts") or {}
    properties = ctx.domain.links.get("implementation_properties") or {}
    if ctx.domain.name != "stash" and not contracts and not properties:
        return
    profiles = json.loads(ctx.tree.read(PROFILES) or "{}")
    api_rows = [line.split("\t", 1) for line in (ctx.tree.read(API_LEDGER) or "").splitlines()[1:] if "\t" in line]
    api_profiles = {profile for _, profile in api_rows}
    if ctx.domain.name == "stash":
        expected = {
            profile
            for api, profile in api_rows
            if api.startswith(STASH_BUFFER_API) and profile.startswith("stash-buffer-")
        }
        for name in sorted(expected - contracts.keys()):
            yield ctx.finding("public-contract", name, f"{API_LEDGER} が参照する契約が public_contracts に無い")
    implemented = {
        row.get("contract")
        for row in properties.values()
        if isinstance(row, dict) and isinstance(row.get("contract"), str)
    }
    for name, row in contracts.items():
        if not isinstance(row, dict):
            yield ctx.finding("public-contract", name, "契約の行が対応表でない")
            continue
        if not row.get("pekko_sources"):
            yield ctx.finding("public-contract", name, "pekko_sources に原典の根拠を書く")
        if name not in api_profiles:
            yield ctx.finding("public-contract", name, f"{API_LEDGER} にこの契約を使う公開 API が無い")
        if name not in implemented:
            yield ctx.finding("public-contract", name, "implementation_properties に対応する性質が無い")
        profile = profiles.get(name)
        if not isinstance(profile, dict):
            yield ctx.finding("public-contract", name, f"{PROFILES} にこの契約のプロファイルが無い")
        else:
            for field in ("quint", "mbt"):
                if not isinstance(profile.get(field), list) or not profile[field]:
                    yield ctx.finding("public-contract", name, f"{field} の証拠がプロファイルに無い")
        if "difference" in row or "approval" in row:
            difference = str(row.get("difference") or "")
            if not DIFFERENCE.fullmatch(difference) or ctx.tree.read(difference) is None:
                yield ctx.finding("public-contract", name, f"difference の差異記録 {difference!r} が無い")
            if not row.get("approval"):
                yield ctx.finding("public-contract", name, "approval に差異の承認状況を書く")
    yield from check_implementation(ctx, contracts, properties)
