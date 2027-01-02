#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Policy invariant tests and negative controls for `renovate.json` (#494)."""

from __future__ import annotations

import copy
import json
import re
import subprocess
import tempfile
import unittest
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, Callable

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
RENOVATE_JSON = ROOT / "renovate.json"
EXPECTED_SCHEMA = "https://docs.renovatebot.com/renovate-schema.json"
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
RELEASE_AGE_RE = re.compile(r"^[1-9]\d*\s+days?$")
FIRST_PARTY_GROUP = "fraktor-config first-party crates"
FIRST_PARTY_CRATES = (
    "fraktor-config",
    "fraktor-config-adaptor-std",
    "fraktor-config-domain",
    "fraktor-config-kernel",
    "fraktor-config-port",
)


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


@dataclass(frozen=True)
class Target:
    """One dependency Renovate would update: its manager, package name, and manifest file."""

    manager: str
    package: str
    file: str


@dataclass(frozen=True)
class ProtectedTargets:
    quint: tuple[Target, ...]
    internal_crates: tuple[Target, ...]
    actions: tuple[Target, ...]


def _glob_regex(pattern: str) -> re.Pattern[str]:
    """minimatch as Renovate uses it: `**/` spans directories, `*` and `?` stay inside one."""
    out, i = [], 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    return re.compile("".join(out) + r"\Z")


REGEX_PATTERN = re.compile(r"^/(.*)/(i?)$")


def _pattern_matches(pattern: str, value: str) -> bool:
    regex = REGEX_PATTERN.match(pattern)
    if regex:
        return re.search(regex.group(1), value, re.IGNORECASE if regex.group(2) else 0) is not None
    return _glob_regex(pattern).match(value) is not None


def _patterns_match(patterns: Any, value: str) -> bool:
    """Renovate list semantics: some positive pattern (or none given) matches and no `!` pattern does."""
    if not isinstance(patterns, list):
        return True
    positives = [p for p in patterns if isinstance(p, str) and not p.startswith("!")]
    negatives = [p[1:] for p in patterns if isinstance(p, str) and p.startswith("!")]
    if positives and not any(_pattern_matches(p, value) for p in positives):
        return False
    return not any(_pattern_matches(p, value) for p in negatives)


TARGET_SELECTORS = frozenset({"matchManagers", "matchFileNames", "matchPackageNames"})


def _is_conditional(rule: dict[str, Any]) -> bool:
    """A rule with selectors on the update itself (`matchUpdateTypes`, `matchCurrentVersion`, ...)
    applies to some updates of a target and not others."""
    return any(key.startswith(("match", "exclude")) and key not in TARGET_SELECTORS for key in rule)


def _rule_applies(rule: dict[str, Any], target: Target) -> bool:
    """Every target selector of a rule must match."""
    managers = rule.get("matchManagers")
    if isinstance(managers, list) and target.manager not in managers:
        return False
    return _patterns_match(rule.get("matchFileNames"), target.file) and _patterns_match(
        rule.get("matchPackageNames"), target.package
    )


def worst_case_setting(rules: list[dict[str, Any]], target: Target, key: str, unsafe: Callable[[Any], bool]) -> Any:
    """The value of `key` for the worst update of the target, later matching rules winning.

    A conditional rule covers only some updates, so it can make the value unsafe but never safe again.
    """
    value = None
    for rule in rules:
        if key not in rule or not _rule_applies(rule, target):
            continue
        if _is_conditional(rule) and not unsafe(rule[key]):
            continue
        value = rule[key]
    return value


def _enabled(value: Any) -> bool:
    return value is not False


def _automerged(value: Any) -> bool:
    return value is True


USES_RE = re.compile(r"^\s*-?\s*uses:\s*['\"]?([^@\s'\"]+)@", re.MULTILINE)
CRATE_NAME_RE = re.compile(r'^name\s*=\s*"(fraktor-[^"]+)"', re.MULTILINE)


def repo_protected_targets(repo_root: Path) -> ProtectedTargets:
    """Every Quint dependency, internal crate reference, and action reference tracked in the repository."""
    files = subprocess.run(
        ["git", "ls-files"], cwd=repo_root, check=True, capture_output=True, text=True
    ).stdout.splitlines()

    def text(path: str) -> str:
        return (repo_root / path).read_text(encoding="utf-8")

    package_jsons = [f for f in files if f == "package.json" or f.endswith("/package.json")]
    quint = tuple(Target("npm", "@informalsystems/quint", f) for f in package_jsons if "@informalsystems/quint" in text(f))
    manifests = [f for f in files if f == "Cargo.toml" or f.endswith("/Cargo.toml")]
    crates = sorted({name for f in manifests for name in CRATE_NAME_RE.findall(text(f))})
    internal = tuple(Target("cargo", crate, f) for crate in crates for f in manifests)
    action_files = [
        f
        for f in files
        if (f.startswith(".github/workflows/") and f.endswith((".yml", ".yaml")))
        or (f.startswith(".github/actions/") and f.endswith(("action.yml", "action.yaml")))
    ]
    actions = tuple(
        Target("github-actions", "/".join(ref.split("/")[:2]), f)
        for f in action_files
        for ref in sorted(set(USES_RE.findall(text(f))))
        if not ref.startswith(("./", "docker://"))
    )
    return ProtectedTargets(quint, internal, actions)


def _matches_quint(rule: dict[str, Any]) -> bool:
    names = rule.get("matchPackageNames")
    return isinstance(names, list) and "@informalsystems/quint" in names


def _check_first_party_fallback(rules: list[dict[str, Any]]) -> list[str]:
    """Renovate takes a release whose event sync-first-party-crates.yml has lost, whatever the kind of update."""
    wanted: dict[str, tuple[str, Callable[[Any], bool]]] = {
        "enabled": ("true", lambda value: value is not True),
        "groupName": (repr(FIRST_PARTY_GROUP), lambda value: value != FIRST_PARTY_GROUP),
        "minimumReleaseAge": ("at least one day", lambda value: not RELEASE_AGE_RE.match(str(value))),
    }
    return [
        f"{crate} must have a fallback rule whose {key} is {text}"
        for crate in FIRST_PARTY_CRATES
        for key, (text, unsafe) in wanted.items()
        if unsafe(worst_case_setting(rules, Target("cargo", crate, "Cargo.toml"), key, unsafe))
    ]


def _check_package_rules(config: dict[str, Any], targets: ProtectedTargets) -> list[str]:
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
    errors.extend(_check_first_party_fallback(dict_rules))

    for target in targets.quint:
        if _enabled(worst_case_setting(dict_rules, target, "enabled", _enabled)):
            errors.append(f"a later packageRule re-enables @informalsystems/quint in {target.file}")
    for target in targets.internal_crates:
        if _enabled(worst_case_setting(dict_rules, target, "enabled", _enabled)):
            errors.append(f"a later packageRule re-enables internal crate {target.package} in {target.file}")
    for target in targets.actions:
        if _automerged(worst_case_setting(dict_rules, target, "automerge", _automerged)):
            errors.append(f"a later packageRule turns on github-actions automerge for {target.package} in {target.file}")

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


def validate_renovate_config(config: dict[str, Any], repo_root: Path, targets: ProtectedTargets) -> list[str]:
    """Validate Renovate policy invariants and return a list of violation messages."""
    errors = _check_top_level(config)
    errors.extend(_check_package_rules(config, targets))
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
        errors = validate_renovate_config(config, ROOT, repo_protected_targets(ROOT))
        self.assertEqual(errors, [], f"renovate.json policy violations: {errors}")

    def test_the_repo_inventory_finds_every_protected_class(self) -> None:
        targets = repo_protected_targets(ROOT)
        self.assertIn(Target("npm", "@informalsystems/quint", "package.json"), targets.quint)
        self.assertGreaterEqual(len({t.package for t in targets.internal_crates}), 20)
        self.assertIn("actions/checkout", {t.package for t in targets.actions})
        self.assertIn("Swatinem/rust-cache", {t.package for t in targets.actions})

    def test_dependabot_config_does_not_exist(self) -> None:
        self.assertFalse((ROOT / ".github" / "dependabot.yml").exists())


FIXTURE_TARGETS = ProtectedTargets(
    quint=(Target("npm", "@informalsystems/quint", "package.json"),),
    internal_crates=tuple(
        Target("cargo", crate, manifest)
        for crate in ("fraktor-actor", "fraktor-actor-port")
        for manifest in ("Cargo.toml", "crates/actor/bundle/Cargo.toml")
    ),
    actions=tuple(
        Target("github-actions", action, workflow)
        for action in ("actions/checkout", "actions/setup-node")
        for workflow in (".github/workflows/ci.yml",)
    ),
)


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
                {
                    "description": "Fallback for the first-party crates",
                    "matchManagers": ["cargo"],
                    "matchPackageNames": ["/^fraktor-config(-.*)?$/"],
                    "enabled": True,
                    "groupName": FIRST_PARTY_GROUP,
                    "minimumReleaseAge": "1 day",
                },
            ],
        }

    def test_baseline_fixture_is_valid(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(validate_renovate_config(self._valid_config(), Path(tmp), FIXTURE_TARGETS), [])

    def _errors_after(self, edit: Callable[[list[dict[str, Any]]], Any]) -> list[str]:
        """The violations after `edit` changed the package rules, whose last one is the fallback."""
        cfg = self._valid_config()
        edit(cfg["packageRules"])
        with tempfile.TemporaryDirectory() as tmp:
            return validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)

    def test_rejects_a_first_party_fallback_that_does_not_apply(self) -> None:
        def fallback(key: str, text: str) -> list[str]:
            return [f"{crate} must have a fallback rule whose {key} is {text}" for crate in FIRST_PARTY_CRATES]

        enabled, group = fallback("enabled", "true"), fallback("groupName", repr(FIRST_PARTY_GROUP))
        age = fallback("minimumReleaseAge", "at least one day")
        cases: dict[str, tuple[Callable[[list[dict[str, Any]]], Any], list[str]]] = {
            "missing": (lambda rules: rules.pop(), [*enabled, *group, *age]),
            "disabled": (lambda rules: rules[-1].update(enabled=False), enabled),
            "silent about enabled": (lambda rules: rules[-1].pop("enabled"), enabled),
            "before the disabling rule": (lambda rules: rules.insert(0, rules.pop()), [*enabled, *group]),
            "before the group of every crate": (lambda rules: rules.insert(3, rules.pop()), group),
            "without a release age": (lambda rules: rules[-1].pop("minimumReleaseAge"), age),
            "for patches alone": (lambda rules: rules[-1].update(matchUpdateTypes=["patch"]), [*enabled, *group, *age]),
        }
        for name, (edit, expected) in cases.items():
            with self.subTest(name):
                self.assertEqual(sorted(self._errors_after(edit)), sorted(expected))

    def test_rejects_a_first_party_fallback_that_leaves_one_crate_out(self) -> None:
        for left_out in FIRST_PARTY_CRATES:
            with self.subTest(left_out):
                names = [crate for crate in FIRST_PARTY_CRATES if crate != left_out]
                errors = self._errors_after(lambda rules: rules[-1].update(matchPackageNames=names))
                self.assertEqual(len(errors), 3, errors)
                self.assertTrue(all(error.startswith(f"{left_out} must have a fallback rule") for error in errors))

    def test_rejects_a_first_party_fallback_that_takes_internal_crates_along(self) -> None:
        errors = self._errors_after(lambda rules: rules[-1].update(matchPackageNames=["/^fraktor-/"]))
        self.assertIn("a later packageRule re-enables internal crate fraktor-actor in Cargo.toml", errors)

    def test_rejects_pr_concurrent_limit_above_two(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["prConcurrentLimit"] = 3
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("prConcurrentLimit" in err for err in errors), errors)

    def test_rejects_reenabled_quint(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"][0]["enabled"] = True
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("@informalsystems/quint" in err for err in errors), errors)

    def test_rejects_github_actions_automerge_true(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"][2]["automerge"] = True
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("github-actions" in err and "automerge" in err for err in errors), errors)

    def test_rejects_missing_semantic_commit_type_all_chore(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["extends"].remove(":semanticCommitTypeAll(chore)")
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("semanticCommitTypeAll" in err for err in errors), errors)

    def test_rejects_a_later_rule_overriding_a_hold(self) -> None:
        overrides = {
            "@informalsystems/quint": {"matchPackageNames": ["@informalsystems/quint"], "enabled": True},
            "/^fraktor-/": {"matchManagers": ["cargo"], "matchPackageNames": ["fraktor-actor"], "enabled": True},
            "github-actions automerge": {"matchManagers": ["github-actions", "npm"], "automerge": True},
            "quint glob": {"matchPackageNames": ["@informalsystems/*"], "enabled": True},
            "one other internal crate": {
                "matchManagers": ["cargo"],
                "matchPackageNames": ["fraktor-actor-port"],
                "enabled": True,
            },
            "one other action": {
                "matchManagers": ["github-actions", "npm"],
                "matchPackageNames": ["actions/setup-node"],
                "automerge": True,
            },
            "a negation that keeps quint": {"matchPackageNames": ["!left-pad"], "enabled": True},
            "a file glob that reaches the root manifest": {"matchFileNames": ["**/package.json"], "enabled": True},
        }
        for expected, override in overrides.items():
            with self.subTest(override=expected):
                cfg = copy.deepcopy(self._valid_config())
                cfg["packageRules"].append(override)
                with tempfile.TemporaryDirectory() as tmp:
                    errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
                self.assertTrue(any("later packageRule" in err for err in errors), errors)

    def test_a_conditional_rule_cannot_restore_a_broken_hold(self) -> None:
        unconditional_breaks = {
            "quint": {"matchPackageNames": ["@informalsystems/quint"], "enabled": True},
            "internal crates": {"matchManagers": ["cargo"], "matchPackageNames": ["/^fraktor-/"], "enabled": True},
            "github-actions": {"matchManagers": ["github-actions"], "automerge": True},
        }
        for name, broken in unconditional_breaks.items():
            with self.subTest(hold=name):
                patch_only_restore = {key: value for key, value in broken.items() if key.startswith("match")}
                patch_only_restore["matchUpdateTypes"] = ["patch"]
                patch_only_restore.update({key: not value for key, value in broken.items() if not key.startswith("match")})
                cfg = copy.deepcopy(self._valid_config())
                cfg["packageRules"] += [broken, patch_only_restore]
                with tempfile.TemporaryDirectory() as tmp:
                    errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
                self.assertTrue(any("later packageRule" in err for err in errors), errors)

    def test_a_conditional_rule_that_breaks_a_hold_is_rejected(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"].append({"matchPackageNames": ["@informalsystems/quint"], "matchUpdateTypes": ["major"], "enabled": True})
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("@informalsystems/quint" in err and "later packageRule" in err for err in errors), errors)

    def test_a_rule_whose_other_selectors_miss_leaves_the_holds_intact(self) -> None:
        misses = {
            "an unrelated manifest": {"matchManagers": ["npm"], "matchFileNames": ["not-a-real-manifest.json"], "enabled": True},
            "a negation of quint": {"matchPackageNames": ["!@informalsystems/quint"], "enabled": True, "matchManagers": ["npm"]},
            "a glob that does not cross a slash": {"matchPackageNames": ["@informalsystems"], "enabled": True},
        }
        for name, rule in misses.items():
            with self.subTest(rule=name):
                cfg = copy.deepcopy(self._valid_config())
                cfg["packageRules"].append(rule)
                with tempfile.TemporaryDirectory() as tmp:
                    self.assertEqual(validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS), [])

    def test_an_earlier_rule_does_not_override_a_hold(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        cfg["packageRules"].insert(0, {"matchPackageNames": ["@informalsystems/quint"], "enabled": True})
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS), [])

    def test_rejects_missing_minimum_release_age(self) -> None:
        cfg = copy.deepcopy(self._valid_config())
        del cfg["minimumReleaseAge"]
        with tempfile.TemporaryDirectory() as tmp:
            errors = validate_renovate_config(cfg, Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("minimumReleaseAge" in err for err in errors), errors)

    def test_rejects_dependabot_file_presence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gh = Path(tmp) / ".github"
            gh.mkdir()
            (gh / "dependabot.yml").write_text("version: 2\n", encoding="utf-8")
            errors = validate_renovate_config(self._valid_config(), Path(tmp), FIXTURE_TARGETS)
        self.assertTrue(any("dependabot.yml" in err for err in errors), errors)


if __name__ == "__main__":
    unittest.main()
