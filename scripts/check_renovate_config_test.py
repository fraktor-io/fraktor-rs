#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Policy invariant tests and negative controls for `renovate.json` (#494)."""

from __future__ import annotations

import copy
import json
import re
import tempfile
import unittest
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
RENOVATE_JSON = ROOT / "renovate.json"
EXPECTED_SCHEMA = "https://docs.renovatebot.com/renovate-schema.json"
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
RELEASE_AGE_RE = re.compile(r"^[1-9]\d*\s+days?$")


def _check_top_level(config: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if config.get("$schema") != EXPECTED_SCHEMA:
        errors.append(f"$schema must be {EXPECTED_SCHEMA!r}")
    if config.get("enabled") is not True:
        errors.append("enabled must be true")
    extends = config.get("extends")
    if not isinstance(extends, list) or "helpers:pinGitHubActionDigests" not in extends:
        errors.append("extends must include 'helpers:pinGitHubActionDigests'")
    # config:recommended makes dependency updates fix(deps), overriding a top-level semanticCommitType.
    if not isinstance(extends, list) or ":semanticCommitTypeAll(chore)" not in extends:
        errors.append("extends must include ':semanticCommitTypeAll(chore)' so every update is chore(deps)")
    if config.get("timezone") != "Asia/Tokyo":
        errors.append("timezone must be 'Asia/Tokyo'")
    schedule = config.get("schedule")
    if (
        not isinstance(schedule, list)
        or not schedule
        or not all(isinstance(entry, str) and any(day in entry.lower() for day in WEEKDAYS) for entry in schedule)
    ):
        errors.append("schedule must be a non-empty weekly Renovate schedule")
    if config.get("semanticCommits") != "enabled":
        errors.append("semanticCommits must be 'enabled'")
    if config.get("semanticCommitType") != "chore" or config.get("semanticCommitScope") != "deps":
        errors.append("semanticCommitType/semanticCommitScope must produce chore(deps) commits")
    limit = config.get("prConcurrentLimit")
    if not isinstance(limit, int) or isinstance(limit, bool) or not (1 <= limit <= 2):
        errors.append("prConcurrentLimit must be an integer between 1 and 2")
    min_age = config.get("minimumReleaseAge")
    if not isinstance(min_age, str) or not RELEASE_AGE_RE.match(min_age):
        errors.append("minimumReleaseAge must be configured in days (e.g. '7 days')")
    return errors


def _rule_applies(rule: dict[str, Any], manager: str, package: str) -> bool:
    managers = rule.get("matchManagers")
    if managers is not None and manager not in managers:
        return False
    names = rule.get("matchPackageNames")
    if names is None:
        return True
    for name in names:
        if name.startswith("/") and name.endswith("/") and len(name) > 1:
            if re.search(name[1:-1], package):
                return True
        elif name == package:
            return True
    return False


def effective_setting(rules: list[dict[str, Any]], manager: str, package: str, key: str) -> Any:
    """The value of `key` after every rule matching the package applies in order, later rules winning."""
    value = None
    for rule in rules:
        if key in rule and _rule_applies(rule, manager, package):
            value = rule[key]
    return value


def _matches_quint(rule: dict[str, Any]) -> bool:
    names = rule.get("matchPackageNames")
    return isinstance(names, list) and "@informalsystems/quint" in names


def _check_package_rules(config: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    rules = config.get("packageRules")
    if not isinstance(rules, list) or not rules:
        return ["packageRules must be a non-empty list"]
    dict_rules = [rule for rule in rules if isinstance(rule, dict)]

    quint_rules = [rule for rule in dict_rules if _matches_quint(rule)]
    if not quint_rules or not any(
        rule.get("enabled") is False and "patches/" in str(rule.get("description", "")) for rule in quint_rules
    ):
        errors.append("@informalsystems/quint must be explicitly disabled with a patches/ explanation")

    gha_rules = [rule for rule in dict_rules if rule.get("matchManagers") == ["github-actions"]]
    if not gha_rules or not all(rule.get("automerge") is False for rule in gha_rules):
        errors.append("github-actions rule must set automerge to false")
    gha_groups = {rule.get("groupName") for rule in gha_rules if isinstance(rule.get("groupName"), str) and rule.get("groupName")}
    if not gha_groups:
        errors.append("github-actions rule must define its own groupName")
    other_groups = {
        rule.get("groupName")
        for rule in dict_rules
        if rule.get("matchManagers") != ["github-actions"] and isinstance(rule.get("groupName"), str)
    }
    if gha_groups & other_groups:
        errors.append("github-actions groupName must be isolated from other ecosystems")

    cargo_internal = [
        rule
        for rule in dict_rules
        if isinstance(rule.get("matchManagers"), list)
        and "cargo" in rule["matchManagers"]
        and isinstance(rule.get("matchPackageNames"), list)
        and "/^fraktor-/" in rule["matchPackageNames"]
        and rule.get("enabled") is False
    ]
    if not cargo_internal:
        errors.append("internal /^fraktor-/ workspace crates must be disabled for cargo")

    if effective_setting(dict_rules, "npm", "@informalsystems/quint", "enabled") is not False:
        errors.append("a later packageRule re-enables @informalsystems/quint")
    if effective_setting(dict_rules, "cargo", "fraktor-actor", "enabled") is not False:
        errors.append("a later packageRule re-enables internal /^fraktor-/ workspace crates")
    if effective_setting(dict_rules, "github-actions", "actions/checkout", "automerge") is True:
        errors.append("a later packageRule turns on github-actions automerge")

    for manager in ("cargo", "npm", "pip_requirements"):
        grouped = any(
            isinstance(rule.get("matchManagers"), list)
            and manager in rule["matchManagers"]
            and isinstance(rule.get("matchUpdateTypes"), list)
            and {"minor", "patch"}.issubset(set(rule["matchUpdateTypes"]))
            and isinstance(rule.get("groupName"), str)
            and bool(rule["groupName"])
            for rule in dict_rules
        )
        if not grouped:
            errors.append(f"{manager} must have a grouped minor/patch packageRule")
    return errors


def _check_lean_toolchain_ignored(config: dict[str, Any]) -> list[str]:
    ignore_paths = config.get("ignorePaths")
    if isinstance(ignore_paths, list) and any(
        isinstance(pattern, str) and fnmatchcase("tools/lean/lean-toolchain", pattern) for pattern in ignore_paths
    ):
        return []
    rules = config.get("packageRules")
    if isinstance(rules, list) and any(
        isinstance(rule, dict)
        and rule.get("enabled") is False
        and isinstance(rule.get("matchFileNames"), list)
        and any(
            isinstance(pattern, str) and fnmatchcase("tools/lean/lean-toolchain", pattern)
            for pattern in rule["matchFileNames"]
        )
        for rule in rules
    ):
        return []
    return ["tools/lean/lean-toolchain must be ignored so Lean toolchain pins are not modified"]


def validate_renovate_config(config: dict[str, Any], repo_root: Path) -> list[str]:
    """Validate Renovate policy invariants and return a list of violation messages."""
    errors = _check_top_level(config)
    errors.extend(_check_package_rules(config))
    errors.extend(_check_lean_toolchain_ignored(config))
    if (repo_root / ".github" / "dependabot.yml").exists():
        errors.append(".github/dependabot.yml must not exist alongside renovate.json")
    return errors


def load_renovate_config(path: Path = RENOVATE_JSON) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise TypeError("renovate.json root must be a JSON object")
    return data


class RenovateConfigPolicyTest(unittest.TestCase):
    def test_repo_renovate_config_satisfies_all_policy_invariants(self) -> None:
        config = load_renovate_config()
        errors = validate_renovate_config(config, ROOT)
        self.assertEqual(errors, [], f"renovate.json policy violations: {errors}")

    def test_dependabot_config_does_not_exist(self) -> None:
        self.assertFalse((ROOT / ".github" / "dependabot.yml").exists())


class RenovateConfigNegativeControlTest(unittest.TestCase):
    def _valid_config(self) -> dict[str, Any]:
        return {
            "$schema": EXPECTED_SCHEMA,
            "enabled": True,
            "extends": ["config:recommended", ":semanticCommitTypeAll(chore)", "helpers:pinGitHubActionDigests"],
            "timezone": "Asia/Tokyo",
            "schedule": ["before 6am on Monday"],
            "semanticCommits": "enabled",
            "semanticCommitType": "chore",
            "semanticCommitScope": "deps",
            "prConcurrentLimit": 2,
            "minimumReleaseAge": "7 days",
            "ignorePaths": ["**/node_modules/**", "**/lean-toolchain"],
            "packageRules": [
                {
                    "description": "Hold quint due to patches/ tar@8 workaround",
                    "matchManagers": ["npm"],
                    "matchPackageNames": ["@informalsystems/quint"],
                    "enabled": False,
                },
                {
                    "description": "Disable internal workspace crates",
                    "matchManagers": ["cargo"],
                    "matchPackageNames": ["/^fraktor-/"],
                    "enabled": False,
                },
                {
                    "description": "Isolate GitHub Actions updates",
                    "matchManagers": ["github-actions"],
                    "groupName": "github-actions",
                    "automerge": False,
                },
                {
                    "description": "Group cargo minor/patch",
                    "matchManagers": ["cargo"],
                    "matchUpdateTypes": ["minor", "patch"],
                    "groupName": "cargo-minor-patch",
                },
                {
                    "description": "Group npm minor/patch",
                    "matchManagers": ["npm"],
                    "matchUpdateTypes": ["minor", "patch"],
                    "groupName": "npm-minor-patch",
                },
                {
                    "description": "Group python minor/patch",
                    "matchManagers": ["pip_requirements"],
                    "matchUpdateTypes": ["minor", "patch"],
                    "groupName": "python-minor-patch",
                },
            ],
        }

    def test_baseline_fixture_is_valid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(validate_renovate_config(self._valid_config(), Path(tmp)), [])

    def test_rejects_pr_concurrent_limit_above_two(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["prConcurrentLimit"] = 3
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp))
        self.assertTrue(any("prConcurrentLimit" in err for err in errors), errors)

    def test_rejects_reenabled_quint(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"][0]["enabled"] = True
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp))
        self.assertTrue(any("@informalsystems/quint" in err for err in errors), errors)

    def test_rejects_github_actions_automerge_true(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"][2]["automerge"] = True
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp))
        self.assertTrue(any("github-actions" in err and "automerge" in err for err in errors), errors)

    def test_rejects_missing_semantic_commit_type_all_chore(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["extends"].remove(":semanticCommitTypeAll(chore)")
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp))
        self.assertTrue(any("semanticCommitTypeAll" in err for err in errors), errors)

    def test_rejects_a_later_rule_overriding_a_hold(self) -> None:
        overrides = {
            "@informalsystems/quint": {"matchPackageNames": ["@informalsystems/quint"], "enabled": True},
            "/^fraktor-/": {"matchManagers": ["cargo"], "matchPackageNames": ["fraktor-actor"], "enabled": True},
            "github-actions automerge": {"matchManagers": ["github-actions", "npm"], "automerge": True},
        }
        for expected, override in overrides.items():
            with self.subTest(override=expected):
                cfg = copy.deepcopy(self._valid_config())
                cfg["packageRules"].append(override)
                with tempfile.TemporaryDirectory() as tmp:
                    errors = validate_renovate_config(cfg, Path(tmp))
                self.assertTrue(any("later packageRule" in err for err in errors), errors)

    def test_an_earlier_rule_does_not_override_a_hold(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"].insert(0, {"matchPackageNames": ["@informalsystems/quint"], "enabled": True})
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(validate_renovate_config(cfg, Path(tmp)), [])

    def test_rejects_missing_minimum_release_age(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        del cfg["minimumReleaseAge"]
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp))
        self.assertTrue(any("minimumReleaseAge" in err for err in errors), errors)

    def test_rejects_dependabot_file_presence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gh = Path(tmp) / ".github"
            gh.mkdir()
            (gh / "dependabot.yml").write_text("version: 2\n", encoding="utf-8")
            errors = validate_renovate_config(self._valid_config(), Path(tmp))
        self.assertTrue(any("dependabot.yml" in err for err in errors), errors)


if __name__ == "__main__":
    unittest.main()
