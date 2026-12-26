"""The fixture of crates/actor/kernel/specs/interface/deploy_fallback_contract.qnt (#1358)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture


def project(_field: str, value: object) -> object:
    """Each ITF map, as a list of its key-value pairs, which the replay decodes."""
    if isinstance(value, dict):
        if "#map" in value:
            return [[project(_field, key), project(_field, item)] for key, item in value["#map"]]
        return {field: project(field, item) for field, item in value.items()}
    return value


FIXTURE = actor_fixture(
    "deploy_fallback",
    runs=(
        "overridableInExplicitDeploymentTest",
        "overridableInConfigEvenWithExplicitDeploymentTest",
        "givenPoolFillsUnsetFromPropsPoolTest",
        "givenFromConfigReplacesPoolTest",
        "givenGroupAndCustomReplaceTest",
        "noRouterKeepsPropsRouterTest",
        "consecutiveNamesTest",
        "pathScopeAndConfigTest",
        "sectionNamesWinForPlainActorTest",
        "givenBalancingPoolTakesOnlyTheStrategyTest",
        "givenHashingPoolTakesTheHashMappingTest",
        "givenHashingGroupAndSectionHashingPoolTest",
        "sectionHashingPoolRefusesAPoolTest",
        "resizerObjectsLayerKeyByKeyTest",
        "explicitZeroIsHeldTest",
        "exploringObjectsLayerKeyByKeyTest",
        "resizerSelectionTest",
    ),
    fields=("props", "given", "created", "parsed", "last"),
    project=project,
    mutants=(
        # The code deployment wins over the section of the path at the spawn.
        Mutant(
            "code_beats_section",
            (
                (
                    "      val r = routerWithFallback(section.router, p.router)",
                    "      val r = routerWithFallback(p.router, section.router)",
                ),
            ),
            runs=("overridableInConfigEvenWithExplicitDeploymentTest",),
            violates=("sectionRouterWins", "spawnAt"),
        ),
        # An empty dispatcher or mailbox of the deployment replaces the props'.
        Mutant(
            "empty_name_overrides",
            (
                (
                    '  pure def givenOr(preferred: str, fallback: str): str = if (preferred == "") fallback else preferred',
                    "  pure def givenOr(preferred: str, fallback: str): str = preferred",
                ),
            ),
            runs=("consecutiveNamesTest",),
            violates=("givenSettingsWin", "withDeploy"),
        ),
        # The upper `resizer` object is taken whole, losing the keys only the lower one holds.
        Mutant(
            "nested_whole",
            (("    if (preferred.held and fallback.held)", "    if (false)"),),
            runs=("resizerObjectsLayerKeyByKeyTest",),
            violates=("givenSettingsWin", "withDeploy"),
        ),
        # A user's router is built from the kept section, which leaves `resizer.enabled` off.
        Mutant(
            "factory_sees_kept",
            (("      factorySeesEnabled: defaultOn,", '      factorySeesEnabled: section.resizer.enabled == "on",'),),
            runs=("resizerSelectionTest",),
            violates=("resizerSelection", "parseSection"),
        ),
        # A section enabling both resizers is not refused; the default one is taken.
        Mutant(
            "both_enabled_not_refused",
            (
                (
                    '      resizer: if (defaultOn and exploringOn) "refused" else if (defaultOn) "default"',
                    '      resizer: if (defaultOn) "default"',
                ),
            ),
            runs=("resizerSelectionTest",),
            violates=("resizerSelection", "parseSection"),
        ),
    ),
)
