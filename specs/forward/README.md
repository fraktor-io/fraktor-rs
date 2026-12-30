<!-- SPDX-License-Identifier: Apache-2.0 -->
# Forward Specifications

English | [日本語](README.ja.md)

> **Where the crates live.** The `fraktor-config-*` crates moved to [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) and come from crates.io since version 0.1.0. The paths under `crates/config/` and the `Config*` Lean targets, `config-*` replays, and `config_*` specs and fuzz targets that this page names are in that repository.

Forward specifications trace requirements to an upstream library other than Apache Pekko. Today that is Lightbend `config` v1.4.9 for the `fraktor-config-*` family (#974). Reverse drafts traced to Pekko v2.0.0 stay in `specs/requirements/`. The [Config forward specification plan](../../docs/design/config-forward-specs.md) names the domains and their requirements, and section 9.3 of the [Config architecture](../../docs/design/config-hocon-architecture.md) places the tree.

## Layout

Each domain has one directory, `specs/forward/<domain>/`, with four files.

| File | Content |
|---|---|
| `srs.yaml` | `SRS-<CODE>-NNN` requirements. `000` is the root requirement. |
| `ears.yaml` | `EARS-<CODE>-NNN` statements, each with a parent SRS and a pattern from `specs/requirements/ears-patterns.yaml`, in the `en` dialect only. |
| `scenarios.feature` | `@SCN-<CODE>-NNN` scenarios under a `# language: en` header, each tagged with its EARS IDs and one status. |
| `links.yaml` | The `upstream` block and the links of every scenario and negative control. |

## Status

Every scenario carries exactly one status tag. `@status:forward-draft` holds while the slice that adds the scenario is open, and `@status:reviewed` holds after that slice merges with every link green. A scenario with no status tag, with two, with `@status:reverse-draft`, or with any other word is rejected.

## Upstream references

An entry of `upstream_sources` takes one of four forms, and all end in the pinned tag `@v1.4.9`.

| Form | Parts | Example |
|---|---|---|
| `HOCON.md#<anchor>@v1.4.9` | `<anchor>` is a GitHub heading anchor of `HOCON.md`: one or more lowercase ASCII letters, digits, `-`, or `_`. | `HOCON.md#self-referential-substitutions@v1.4.9` |
| `README.md#<anchor>@v1.4.9` | `<anchor>` is a GitHub heading anchor of Lightbend `config` `README.md`: one or more lowercase ASCII letters, digits, `-`, or `_`. | `README.md#optional-system-or-env-variable-overrides@v1.4.9` |
| `<Suite>.scala::<case>@v1.4.9` | `<Suite>` names a suite under `config/src/test/scala/com/typesafe/config/impl/`: an uppercase ASCII letter, then ASCII letters, digits, or `_`. `<case>` names a test case: an ASCII letter or `_`, then ASCII letters, digits, or `_`. | `ConfigSubstitutionTest.scala::substSelfReference@v1.4.9` |
| `config/src/test/resources/<path>@v1.4.9` | `<path>` is one or more `/`-separated segments (never `.` or `..`) of ASCII letters, digits, `-`, `_`, or `.`. | `config/src/test/resources/equiv05/original.conf@v1.4.9` |

A reference never carries a line number or a traversal segment. Each rejected reference names the broken part: an unknown form, a missing or different tag, a bad anchor, a bad suite, a bad case, or a bad resource path.

## `links.yaml`

```yaml
domain: config_resolution
domain_code: CRES
upstream:
  name: lightbend-config
  tag: v1.4.9
  license: Apache-2.0
quint:
  specs:
    - spec: crates/config/kernel/specs/config_resolution.qnt
      model_internal: [init, step]
scenarios:
  SCN-CRES-004:
    quint_runs: [selfReferenceSeesPriorValue]
    quint_invariants: [selfRefReadsBelow]
    mbt_replays: [mbt-replays/config-resolution.json]
    rust_tests: [crates/config/kernel/tests/resolution_test.rs::self_reference_appends_to_prior_value]
    lean_theorems: [ConfigResolve.window_excludes_current]
    fuzz_targets: [config_resolve]
    upstream_sources:
      - HOCON.md#self-referential-substitutions@v1.4.9
      - ConfigSubstitutionTest.scala::substSelfReference@v1.4.9
negative_control_runs:
  - run: selfReferenceReadsCurrentValue
    breaks: [selfRefReadsBelow]
    ears: [EARS-CRES-006]
```

The scenario links are total. Every scenario in `scenarios.feature` has an entry under `scenarios`, and every entry names a scenario in `scenarios.feature`. Every entry has `quint_runs` or a `quint_excluded_reason`. A pure-function domain has no `.qnt`, so each of its entries carries `quint_excluded_reason: pure function; covered by Lean target <Name> and conformance tests`. A fraktor-specific requirement, such as a resource budget, has no upstream case and leaves `upstream_sources` empty.

## Enforcement

The rules above are pure decisions in `tools/xtask/forward-trace-domain`. The Lean target `ForwardTrace` proves `observe_status_*`, `status_closed_set`, `upstream_ref_well_formed`, and `scenario_links_total` for them. The `xtask forward-trace` command (#1002) applies them to this tree and runs in `.github/workflows/requirements-trace.yml`.
