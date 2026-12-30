<!-- SPDX-License-Identifier: Apache-2.0 -->
# Config Forward Specification Plan

> **Where the crates live.** The `fraktor-config-*` crates moved to [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) and come from crates.io since version 0.1.0. The paths under `crates/config/` and the `Config*` Lean targets, `config-*` replays, and `config_*` specs and fuzz targets that this page names are in that repository.

This plan names the SRS, EARS, and Gherkin requirements, the Quint specs, the Lean 4 theorems, and the fuzz oracles for the `fraktor-config-*` family (#974). Each domain's files land in the Phase 1 slice that implements the domain, in the same pull request as the code, tests, and proofs. This document fixes the plan only. In this document, "design" means the [Config architecture](config-hocon-architecture.md), and the [Lightbend `config` v1.4.9 test inventory](config-lightbend-inventory.md) maps every upstream test case to a slice.

## 1. Placement and status

Forward specs live in `specs/forward/<domain>/`, one directory per domain. The existing `specs/requirements/` tree stays reserved for reverse drafts traced to Apache Pekko v2.0.0.

| File | Content | Difference from `specs/requirements/` |
|---|---|---|
| `srs.yaml` | `SRS-<CODE>-NNN` requirements. `000` is the root requirement. | `sources` cite the upstream library (below), not Pekko. |
| `ears.yaml` | `EARS-<CODE>-NNN` statements with a parent SRS and a pattern from `specs/requirements/ears-patterns.yaml`. | `en` dialect only. |
| `scenarios.feature` | `@SCN-<CODE>-NNN` scenarios tagged with EARS IDs and one status. | `# language: en` header. |
| `links.yaml` | Links from scenarios and negative controls to Quint runs, MBT registrations, Rust tests, Lean theorems, fuzz targets, and upstream sources. | `upstream` block instead of `pekko`. Adds `lean_theorems` and `fuzz_targets`. No `pekko-snapshot.json`. |

Status values: `forward-draft` while the slice is open, `reviewed` after the slice merges with every link green. The `xtask forward-trace` command, added by a tooling sub-issue of #974, checks the files. It parses YAML with `serde-saphyr` 3.1.0 (`default-features = false, features = ["deserialize"]`), as design section 9.1 states.

Upstream source references take one of two forms:

- `HOCON.md#<heading-anchor>@v1.4.9`, for example `HOCON.md#self-referential-substitutions@v1.4.9`.
- `<Suite>.scala::<case>@v1.4.9`, where `<Suite>` names a suite under `config/src/test/scala/com/typesafe/config/impl/`, for example `ConfigSubstitutionTest.scala::substSelfReferenceAlongPath@v1.4.9`.

Line numbers and directories are not used, because they make the reference brittle and add nothing the case name lacks.

```yaml
# specs/forward/config_resolution/links.yaml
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

## 2. Domains

One domain is one `.qnt` where a state machine exists. Pure-syntax and pure-arithmetic domains have no `.qnt`. Each of their scenarios carries `quint_excluded_reason: pure function; covered by Lean target <Name> and conformance tests`.

| Domain | Code | `.qnt` | Lean targets | Fuzz targets | Slices |
|---|---|---|---|---|---|
| `config_document` | `CDOC` | none (pure parsing and projection) | `ConfigPath`, `ConfigLiteral`, `ConfigConcat`, `ConfigMerge` | `config_parse` | CFG-01 to CFG-06, CFG-21 |
| `config_units` | `CUNT` | none (pure arithmetic) | `ConfigUnits` | none | CFG-07 |
| `config_merge` | `CMRG` | none (pure decision) | `ConfigMerge` | none | CFG-08, CFG-11, CFG-21 |
| `config_resolution` | `CRES` | `config_resolution.qnt` | `ConfigResolve`, `ConfigEnv` (`ListIndexProbe`) | `config_resolve` | CFG-09 to CFG-15 |
| `config_include` | `CINC` | `config_include.qnt` | `ConfigInclude` | `config_include` | CFG-16, CFG-17, CFG-18 |
| `config_include_sandbox` | `CSBX` | `config_include_sandbox.qnt` | `ConfigInclude` (format selection) | none | CFG-19 |
| `config_load_layering` | `CLOD` | `config_load_layering.qnt` | `ConfigEnv` (`ForceKeyMangling`), `ConfigInclude` (`FileSelection`) | none | CFG-14, CFG-20, Phase 2 facade slices |

Slice IDs (`CFG-NN`) are the sub-issues of #974. The [Lightbend test inventory](config-lightbend-inventory.md#2-totals) defines each one, and each ID is replaced by its issue number once the sub-issues exist. Parsing and querying share one domain, `config_document`, so each parser slice edits one set of spec files instead of two.

Every domain's root requirement `SRS-<CODE>-000` reads: "Observable behavior of the domain matches Lightbend `config` v1.4.9 as documented in `HOCON.md` and exercised by its test suite, except for the differences recorded in `docs/pekko-differences/` and the Phase 1 non-goals of the design."

## 3. Requirement families

Each table lists the SRS families. The EARS column gives representative statements in the `en` patterns. A slice writes the complete EARS set for its families. The scenario count is the planned minimum.

### 3.1 `config_document` (CDOC), parsing

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CDOC-001 | JSON superset | The parser shall accept every valid JSON document and produce the same value tree as a JSON parser. | 3 | `HOCON.md#unchanged-from-json`, `JsonTest`, `TestUtils.validJson` |
| SRS-CDOC-002 | Comments and whitespace | When a `#` or `//` appears outside a quoted string, the tokenizer shall ignore the rest of the line. | 3 | `#comments`, `#whitespace`, `TokenizerTest` |
| SRS-CDOC-003 | Omitted braces and separators | When the document does not start with `{` or `[`, the parser shall treat it as the fields of a root object. | 4 | `#omit-root-braces`, `#key-value-separator`, `#commas`, `ConfParserTest.impliedCommaHandling` |
| SRS-CDOC-004 | Duplicate keys | When two fields with the same key are both objects, the parser shall merge them recursively, and otherwise the later field shall win. | 3 | `#duplicate-keys-and-object-merging`, `ConfParserTest.duplicateKey*` |
| SRS-CDOC-005 | Unquoted and multi-line strings | If an unquoted string contains a forbidden character, then the tokenizer shall report a parse error with the origin line. | 4 | `#unquoted-strings`, `#multi-line-strings`, `equiv05` |
| SRS-CDOC-006 | Value concatenation | When values of the same kind appear on one line, the parser shall concatenate strings, arrays, and objects and keep the whitespace between strings. | 5 | `#value-concatenation`, `ConcatenationTest` |
| SRS-CDOC-007 | Path expressions and keys | When a key is a path expression, the parser shall expand it into nested objects. | 3 | `#path-expressions`, `#paths-as-keys`, `PathTest`, `equiv02` |
| SRS-CDOC-008 | Resource bounds | If nesting depth, document size, or token count exceeds its budget, then the parser shall return a parse error and shall not panic. | 3 | design §9.4 (fraktor-specific) |
| SRS-CDOC-009 | Byte-order mark and line origins | The parser shall accept a leading byte-order mark and shall attach the correct line number to every value. | 2 | `ConfParserTest.acceptBOM*`, `valuesAfter*OriginLine` |

### 3.2 `config_document` (CDOC), queries and rendering

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CDOC-010 | Typed scalar getters | When an application requests a path of another type, the config shall convert between strings, numbers, and booleans as `HOCON.md` specifies, and otherwise return a wrong-type error. | 4 | `#automatic-type-conversions`, `ConfigTest.test01Getting`, `test01Conversions` |
| SRS-CDOC-011 | Integer ranges | If a number is outside the range of the requested integer type, then the config shall return a bad-value error. | 2 | `ConfigTest.integerRangeChecks` |
| SRS-CDOC-012 | Missing and null | If a path is absent, then the config shall return a missing error, and if it is `null`, then the config shall return a null error. | 2 | `ConfigTest.test01Exceptions`, `PublicApiTest.hasPathOrNullWorks` |
| SRS-CDOC-013 | Lists | When an application requests a list from an object with non-negative integer keys, the config shall return the values of those keys in numeric order and ignore other keys. | 3 | `#conversion-of-numerically-indexed-objects-to-arrays`, `PropertiesTest.makeListWithNumericKeys*` |
| SRS-CDOC-014 | Sub-configs and entries | The config shall return sub-trees as configs and shall enumerate leaf paths with quoting where needed. | 2 | `ConfigTest.test01EntrySet`, `PublicApiTest.splitAndJoinPath` |
| SRS-CDOC-015 | Rendering | When a config is rendered as JSON, the renderer shall produce valid JSON that parses back to an equal tree. | 3 | `ConfigTest.renderRoundTrip`, `ConfigValueTest.render*` |

### 3.3 `config_units` (CUNT)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CUNT-001 | Units format | When a unit value is a bare number, the config shall interpret it in the family's default unit. | 2 | `#units-format` |
| SRS-CUNT-002 | Durations | When a duration string carries one of the documented lowercase unit names, the config shall return the exact duration, truncated toward zero below one nanosecond. | 4 | `#duration-format`, `UnitParserTest` |
| SRS-CUNT-003 | Memory sizes | When a size string carries a power-of-two or power-of-ten unit, the config shall return the exact byte count. | 4 | `#size-in-bytes-format`, `ConfigMemorySizeTest` |
| SRS-CUNT-004 | Overflow and bad units | If a unit name is unknown or the value exceeds the target range, then the config shall return a bad-value error. | 3 | `UnitParserTest`, design OD-10 and OD-11 |

### 3.4 `config_merge` (CMRG)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CMRG-001 | Object fallback | When both values are objects, the `with_fallback` operation shall merge them key by key with the receiver winning. | 3 | `#config-object-merging-and-file-merging`, `ConfigTest.merge*` |
| SRS-CMRG-002 | Non-object hiding | When the receiver value is not an object, the `with_fallback` operation shall ignore the fallback value at that path. | 2 | `ConfigTest.mergeOverrideObjectAndPrimitive`, `ignoredMergesDoNothing` |
| SRS-CMRG-003 | Lists do not merge | When both values are lists, the `with_fallback` operation shall keep the receiver list unchanged. | 1 | `ConfigTest.testNoMergeLists`, `testListsWithFallback` |
| SRS-CMRG-004 | Associativity | The merge of three configs shall be the same regardless of grouping. | 1 | `ConfigTest.mergeN`, `mergeOverrideN` |

### 3.5 `config_resolution` (CRES)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CRES-001 | Required substitutions | If a required substitution has no value in the tree or the environment, then the resolver shall fail with an unresolved-substitution error. | 3 | `#substitutions`, `ConfigSubstitutionTest.resolve*` |
| SRS-CRES-002 | Optional substitutions | When an optional substitution has no value, the resolver shall remove the field or array element that holds it. | 3 | `ConfigSubstitutionTest.optional*` |
| SRS-CRES-003 | Cycles | If substitutions form a cycle, then the resolver shall fail with a cycle error that names the chain. | 3 | `ConfigSubstitutionTest.throwOn*Cycle*`, `optionalLinkCyclesActLikeUndefined` |
| SRS-CRES-004 | Self-reference | When a field refers to its own path, the resolver shall read the value defined below it in the merge stack. | 5 | `#self-referential-substitutions`, `substSelfReference*` |
| SRS-CRES-005 | `+=` | When a field uses `+=`, the resolver shall append to the prior list value or start a new list. | 2 | `#the--field-separator` |
| SRS-CRES-006 | Delayed merge | When a substitution appears in a merge stack, the resolver shall merge after substitution in stack order. | 4 | `avoidDelayedMergeObjectResolveProblem*`, `ConfigTest.test09DelayedMerge` |
| SRS-CRES-007 | Environment fallback | When a substitution is absent from the tree and environment fallback is enabled, the resolver shall use the environment variable named by the whole path unless a tree value, including `null`, exists at that path. | 4 | `#substitution-fallback-to-environment-variables`, `fallbackToEnv`, `noFallbackToEnvIfValuesAreNull` |
| SRS-CRES-008 | Environment lists | When a substitution with the `[]` suffix falls back to the environment, the resolver shall collect `NAME_0`, `NAME_1`, ... up to the first missing index. | 3 | `#list-values-from-environment-variables`, `ConfigTest.envVariableListExpansion*` |
| SRS-CRES-009 | Expansion budget | If resolution exceeds its byte or step budget, then the resolver shall fail with an expansion error without allocating past the budget. | 2 | design §9.4 (fraktor-specific) |
| SRS-CRES-010 | Partial reads | While a config is unresolved, the config getters shall return values whose paths involve no substitution. | 1 | `PublicApiTest.canUseSomeValuesWithoutResolving` |

### 3.6 `config_include` (CINC)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CINC-001 | Include syntax | The parser shall accept `include "x"`, `include file("x")`, and `include required(...)` only as object fields. | 3 | `#include-syntax`, `ConfParserTest.includeFile*` |
| SRS-CINC-002 | Merge semantics | When an include appears in an object, the included fields shall merge as if written in place, and later fields of the includer shall override them. | 2 | `#include-semantics-merging`, `ConfigTest.test03Includes` |
| SRS-CINC-003 | Substitution relativization | When an include appears at a nested path, the included substitutions shall resolve relative to that path first and then the root. | 2 | `#include-semantics-substitution`, `ConfigTest.test10DelayedMergeRelativizing` |
| SRS-CINC-004 | Missing and required | If a required include target is missing, then the parser shall fail, and it shall treat a missing optional include as an empty object. | 3 | `#include-semantics-missing-files-and-required-files`, `ConfParserTest.includeRequired*` |
| SRS-CINC-005 | Cycles and budgets | If includes form a cycle or exceed the depth or byte budget, then the parser shall fail with an include error. | 3 | `PublicApiTest.detectIncludeCycle` |
| SRS-CINC-006 | Path policy | If an include target is absolute or climbs above the base root, then the parser shall reject it unless the caller opted in. | 3 | design OD-12 (fraktor-specific) |

### 3.7 `config_include_sandbox` (CSBX)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CSBX-001 | Canonical containment | If the canonical path of an include target lies outside the canonical root, then the file resolver shall reject it unless the caller opted in. | 3 | design OD-12 |
| SRS-CSBX-002 | Extension probing | When an include target has no extension, the file resolver shall load the `.json` and `.conf` files that exist and merge them with `.conf` last. | 2 | `#include-semantics-file-formats-and-extensions` |
| SRS-CSBX-003 | Relative location | The file resolver shall locate a relative target against the includer's directory. | 2 | `#include-semantics-locating-resources`, `ConfigTest.test07IncludingResourcesFromFiles` |
| SRS-CSBX-004 | I/O errors | If reading an existing target fails, then the file resolver shall report an error even for an optional include. | 1 | `#include-semantics-missing-files-and-required-files` |
| SRS-CSBX-005 | Process environment | When a variable is looked up, the environment provider shall compare its name with case on every platform. | 1 | `#note-on-windows-and-case-sensitivity-of-environment-variables` |

### 3.8 `config_load_layering` (CLOD)

| SRS | Title | Representative EARS | Scenarios | Upstream |
|---|---|---|---|---|
| SRS-CLOD-001 | Layer precedence | The config factory shall resolve forced environment overrides over the application layer over registered references. | 2 | `#conventional-configuration-files-for-jvm-apps`, `PublicApiTest.applicationConfCanOverrideReferenceConf` |
| SRS-CLOD-002 | Independent references | If the registered references together do not resolve without the layers above them, then the config factory shall fail the load. | 3 | `PublicApiTest.referenceConfMustResolveIndependently`, `test13-*` resources |
| SRS-CLOD-003 | Forced overrides | Where environment override is enabled, the config factory shall map every `CONFIG_FORCE_` variable to a path by the documented underscore rules. | 3 | `README.md` "Optional system or env variable overrides", `ConfigTest.testEnvVariablesNameMangling`, `PublicApiTest.loadEnvironmentVariablesOverridesIfConfigured` |
| SRS-CLOD-004 | Default off | While environment overrides are not enabled, the config factory shall ignore `CONFIG_FORCE_` variables. | 1 | `PublicApiTest.noSystemVariables` |
| SRS-CLOD-005 | Fraktor module references (Phase 2) | When a facade entry point builds a system from a config, the entry point shall apply its module reference as the lowest layer and explicit setup values as the highest. | 3 per facade | design §8 |
| SRS-CLOD-006 | File syntax | When the caller specifies a syntax, the factory shall use that parser for an exact filename and restrict a basename to the matching extension. | 1 | `PublicApiTest.anySyntax`, `PublicApiTest.canLimitLoadToJson`, `PublicApiTest.canLimitLoadToConf` |

## 4. Quint specs

Every spec is registered in `quint-verify/<name>.json` with `max_steps` 6, `timeout_sec` 60, `full_max_steps` 10, and `full_timeout_sec` 90, then measured. A spec over 48 seconds locally is rewritten before it is registered. Each next-state disjunction and conjunction is fully parenthesized, and every negative control is checked for its `[violation]` line.

### 4.1 `config_resolution.qnt` (kernel)

- **State.** `fields: Key -> List[Def]` (merge stack per key, depth at most 2), `env: Key -> EnvState`, `inProgress: Set[Key]` represented by an integer bitmask, `resolved: Key -> Outcome`, `budget: int` (at most 4), `envFallback: bool`.
- **Actions.** `beginResolve(k)`, `lookup(k, target)`, `selfLookup(k)`, `finishResolve(k)`, `exhaust`.
- **Invariants.**
  - `noPartialSuccess`. The final outcome is a total resolved tree or exactly one error.
  - `cycleIffGraphCycle`. A cycle error occurs exactly when the definition graph without optional edges has a cycle.
  - `optionalMissingRemoves`. A missing optional substitution never yields an error.
  - `selfRefReadsBelow`. A self-reference reads only stack entries below its own.
  - `mergeStackOrder`. A merge stack resolves in definition order, first element winning.
  - `treeHidesEnv`. A key present in the tree, including `null`, never reads the environment.
  - `budgetBound`. Resolved bytes never exceed the budget.
- **Negative controls.** These are `FaultMode` variants replayed in MBT.
  - `skipCycleCheck` breaks `cycleIffGraphCycle`.
  - `selfReferenceReadsCurrentValue` breaks `selfRefReadsBelow`.
  - `envShadowsTree` breaks `treeHidesEnv`.
  - `optionalMissingFails` breaks `optionalMissingRemoves`.
  - `reverseMergeOrder` breaks `mergeStackOrder`.
- **Growth.** CFG-09 creates the domain directory with the requirements its Lean target proves (cycles, verdicts, budgets). CFG-10 lands the spec with required, optional, cycle, partial-read, and budget behavior. CFG-11 adds merge stacks and concatenations that contain substitutions. CFG-12 adds self-reference. CFG-13 adds `+=` against the same invariant. CFG-15 adds environment fallback and list expansion. Each extension updates the fixture, and CFG-11, CFG-12, and CFG-15 each add a negative control.

### 4.2 `config_include.qnt` (kernel)

The spec is `crates/config/kernel/specs/interface/config_include_contract.qnt`. The name follows the layout of `docs/design/spec-kind.md`.

- **State.** `documents: Doc -> Document` (4 documents, one of them outside the base root), where a document has one include statement with a `target` in {present, missing, above the root, absolute}, `required`, whether the statement is `nested` in an object of its own, the place of the field `k` before or after the statement, and whether the document has the field `x` (`hasX`). Every document reads `${?x}`. `optIn: bool`, `opened` and `open: List[Doc]` with at most 2 includes open at once, `asked: int`, `winner`, `at` (the objects around a document), `reads` (what the reference of a document reads), and `outcome`.
- **Actions.** `follow` reads the statement of the innermost open document, and `close` reads its rest. The last `close` resolves the references as well, so that a load needs no step of its own for them.
- **Invariants.** `depthBound`, `cycleReported`, `escapeRejectedUnlessOptIn`, `requiredMissingFails`, `optionalMissingEmpty`, `includerOverridesIncluded`, and `includedSubstitutionRelativized` (a substitution in an included file looks up the include location first, then the root, #1021).
- **Negative controls.** `acceptEscapeByDefault`, `ignoreRequired`, and `rootOnlyLookup` are replayed as walks against the kernel. `noCycleCheck` and `includedOverridesIncluder` break their invariants in `quint test`.
- **Budget.** `quint-verify` uses `max_steps` 4 and `full_max_steps` 6. A load without a cycle needs 6 steps at most, and one with a single include, which is enough for a relative reference, needs 4.

The spec `config_include_cycle_contract.qnt` beside it models one included document in which `x` and `y` refer to each other (#3636). Its state has the place of the statement, the order of the definitions of `x`, the form of the reference, and whether the root has an `x`. Its invariants are `objectReachesReference`, `requiredNeedsValueInside`, and `rootComesSecond`. The negative controls `keepOmission` and `forgiveRequired` are replayed against the kernel.

### 4.3 `config_include_sandbox.qnt` (adaptor-std)

The spec is `crates/config/adaptor-std/specs/interface/config_include_sandbox_contract.qnt`. The name follows the layout of `docs/design/spec-kind.md`.

- **State.** `documents` over a root, a directory in it, and one beside it, each with a JSON and a HOCON document that is absent, readable, or broken. One symbolic `link` in the root leads to a directory or to a document. `optIn: bool`, the last `request`, and its `answer`.
- **Actions.** `step` includes any path with any extension: in the root, below it, climbing out of it, over a detour with `..`, or through the link.
- **Invariants.** `canonicalInsideRootUnlessOptIn`, `lexicalAndCanonicalAgreeWithoutLinks`, `hoconComesLast`, and `onlyAbsentIsPassedOver`.
- **Negative controls.** `lexicalOnly` (skips canonicalization, so the link escapes) and `optInIgnored`.
- **MBT.** Replayed on real temporary directories with a real symbolic link. The registration says `runtime`, as those of the stream, remote, and persistence adaptors do, because `scripts/check_mbt_gate.py` keeps the layer `io-adaptor` for the actor adaptors. The replay is compiled on Unix only, because other platforms need a privilege to make symbolic links.
- **Budget.** An answer depends on the file system and on one request alone, so `quint-verify` uses `max_steps` 2 and `full_max_steps` 3.

### 4.4 `config_load_layering.qnt` (facade)

The spec is `crates/config/bundle/specs/interface/config_factory_load_layering_contract.qnt`. The name follows the layout of `docs/design/spec-kind.md`, which asks for the name of the module.

- **State.** `application`, `first`, and `second`, each with a setting `base` or none, and a setting `copy` that is absent, a text, or `${base}`. `optIn: bool`, and the `outcome` of the last load or file selection. The variable `CONFIG_FORCE_base` is always set.
- **Actions.** `step` either loads documents with or without the opt-in or calls `parseFile` with a filename, entry point, and optional syntax.
- **Invariants.** `precedenceOrder`, `referencesResolveAlone` (all references together resolve without the layers above, or the load fails), `forceEnvOnlyWhenEnabled`, and `syntaxSelection`.
- **Negative controls.** `resolveAfterMerge` (the references are not checked alone, so an application value fills a gap in one), `forceEnvAlways`, and `ignoreSyntax` (HOCON overrides a JSON-only request).
- **MBT.** Replayed through `ConfigFactory::load_with`, `parse_file_with`, and `parse_file_any_syntax_with` on real files in a child process that has the variable. The registration says `runtime`, for the reason in section 4.3.
- **Phase 2.** Adds `moduleReference` and `explicitSetup` actions with the invariant `explicitSetupWins`, replayed through `ActorSystem::from_config` and the other facade entry points.

## 5. Lean 4 theorems

Each target has `tools/lean/targets/<Name>.json` with exact `rust_paths`. One rule decides what a target extracts, and it applies to every target.

- A decision, a table from facts to a verdict, is extracted and proven in Lean.
- A function that converts or scans text is extracted and proven when it is written as a loop that Aeneas extracts with `-loops-to-rec`.
- Any other text conversion stays out of `start_from`. Tests with negative controls cover it, and each control breaks one rule and fails a test.
- `aeneas_flags` is `["-loops-to-rec", "-split-files"]` when an extracted function loops, and `["-split-files"]` otherwise.

Proofs live in `tools/lean/<src_dir>/<Name>/Proofs.lean`. No `sorry`, `admit`, or `axiom`, and no new `omega`.

| Target | Theorems |
|---|---|
| `ConfigPath` | `char_class_total`, `char_class_disjoint`, `forbidden_never_unquoted`, `scan_spans_ordered`, `scan_spans_within_input`, `scan_segments_le_dots_succ`, `scan_segments_le_max_depth`, `scan_rejects_empty_segment`, `scan_quoted_dot_not_separator`, `nesting_depth_le_max`, `nesting_enter_leave_id`, `nesting_consume_monotone`, `nesting_exhaust_err` |
| `ConfigLiteral` | `number_shape_accepts_digits`, `number_shape_accepts_trailing_dot`, `number_shape_accepts_minus_dot_digits`, `number_shape_rejects_leading_dot`, `number_shape_rejects_minus_without_digits`, `number_shape_len_le_input`, `escape_decodes_documented`, `escape_surrogate_pair_combines`, `escape_lone_surrogate_rejected`, `keyword_prefix_exact`, `unquoted_never_starts_with_digit_or_minus`, `double_slash_stops_unquoted`, `newline_separates_fields`, `brace_implies_separator`, `bool_word_documented`, `needs_quotes_iff_unsafe`, `number_rendering_spec`, `nonzero_fraction_uses_display` |
| `ConfigConcat` | `concat_strings_is_string`, `concat_lists_is_list`, `concat_objects_merges`, `concat_mixed_rejected`, `whitespace_kept_between_strings_only`, `index_key_non_negative_only`, `index_order_numeric` |
| `ConfigUnits` | `memory_size_narrow_iff_le_u64_max`, `duration_lookup_documented`, `duration_lookup_rejects_uppercase`, `memory_lookup_documented`, `kibi_is_1024`, `kilo_is_1000`, `binary_multiplier_pow_1024`, `decimal_multiplier_pow_1000`, `integer_converts_exactly`, `fraction_truncates_toward_zero`, `fraction_within_one_unit`, `overflow_iff_exceeds_range`, `zero_is_zero`, `negative_duration_rejected` |
| `ConfigMerge` | `decide_total`, `object_object_merges`, `non_object_hides_fallback`, `unresolved_winner_delays`, `absent_takes_fallback`, `fallback_assoc_on_kinds`, `resolved_non_object_idempotent`, `list_never_merges`, `origin_decide_total`, `origin_sources` |
| `ConfigResolve` | `push_rejects_iff_member`, `push_depth_le_capacity`, `pop_push_id`, `optional_missing_not_error`, `required_missing_not_value`, `window_excludes_current`, `window_strictly_below`, `expansion_bytes_le_max`, `expansion_steps_le_max`, `expansion_exhaust_sticky`, `cycle_omits_iff_optional_inside`, `cycle_separates_inner_from_leading_links`, `cycle_required_link_reports`, `included_lookup_order`, `lookup_ends_for_every_number_of_keys`, `omission_final_iff_no_failed_look_back_below` |
| `ConfigEnv` | `mangle_meets_spec`, `mangle_requires_prefix`, `mangle_triple_to_underscore`, `mangle_double_to_dash`, `mangle_single_to_dot`, `mangle_long_run_rejected`, `mangle_len_le_input`, `mangle_deterministic`, `first_gap_exists`, `probe_stops_at_first_gap`, `probe_count_eq_gap_index`, `env_omitted_child`, `omission_shared_outside_layers`, `omission_stays_apart_behind_layer`, `omission_first_reader_settles`, `known_omission_reuse`, `known_omission_private` |
| `ConfigInclude` | `path_judge_meets_spec`, `accepted_never_above_root`, `parent_escape_rejected_default`, `absolute_rejected_default`, `opt_in_accepts_valid`, `include_enter_iff`, `include_leave_iff`, `include_consume_iff`, `include_depth_le_max`, `include_bytes_le_max`, `include_enter_leave_id`, `include_target_meets_spec`, `include_target_depends_on_includer_iff`, `include_finding_meets_spec`, `include_suffix_spec`, `include_formats_spec`, `file_selection_spec`, `url_judge_meets_spec`, `port_taken_iff` |

`tools/xtask` targets in the tooling sub-issues follow the same rule.

- `CrateBoundary` (`outbound_family_closed`, `inbound_kernel_free`, `remote_kernel_exception_only`, `cluster_kernel_exception_only`, `config_reached_only_by_facade_or_exception`, `facade_optional_only`, `external_crates_rejected`) extracts the config decision, `boundary_verdict`, over package and dependency families. The `crate-boundary` command reads `cargo metadata` into those families. The target also proves the decisions on the cluster family (#884), which `docs/design/cluster-port-plan.md` section 2 describes.
- The existing `MdLinks` target of `md-links-domain` extracts its one `verdict` over the facts of a link. The `md-links` command reads Markdown into those facts.
- `ForwardTrace` (`status_closed_set`, `reverse_draft_rejected`, `upstream_ref_well_formed`, `unknown_form_rejected`, `anchor_excludes_delimiters`, `name_excludes_delimiters`, `scenario_links_total`, `unlinked_scenario_rejected`, `orphan_link_rejected`) extracts the decisions `check_status`, `check_ref`, and `check_links` and the byte classes of the reference parts. Its text conversions, `parse_status` and `upstream_ref`, scan with iterators, so tests with negative controls cover them.

None of these extracted functions loops, so each target uses `["-split-files"]`.

## 6. Fuzz oracles

| Target | Oracle | Regression home |
|---|---|---|
| `config_parse` | no panic. Result is `Ok` or `ConfigError::Parse`. Budgets hold. libFuzzer `-timeout=10` flags superlinear time. | `crates/config/kernel/tests/fuzz_regressions/config_parse-*.bin` |
| `config_resolve` | no panic. Result is resolved, `Cycle`, `UnresolvedSubstitution`, or `ExpansionExceeded`. The expansion budget holds. | `.../fuzz_regressions/config_resolve-*.bin` |
| `config_include` | no panic. Depth and byte budgets hold. Cycles are reported. | `.../fuzz_regressions/config_include-*.bin` |

Each regression file links to its scenario in `links.yaml` under `fuzz_regressions`, so a fuzz finding becomes a traced requirement and not only a test.

**Benchmark.** One CodSpeed case, `config/parse_resolve` in the isolated `benchmarks/codspeed` package (#984), parses and resolves a fixed `reference.conf` and `application.conf` pair on one thread and asserts the resolved values inside every timed iteration. It links to SRS-CRES-004 and SRS-CRES-006 under `benchmarks` in `links.yaml`, so a performance case is traced like a test.

## 7. Traceability summary

| Layer | Count planned for Phase 1 |
|---|---|
| Domains | 7 |
| SRS families (excluding `000` and the Phase 2 SRS-CLOD-005) | 49 |
| Scenarios (minimum, excluding SRS-CLOD-005) | 131 |
| Quint specs | 4, with 22 invariants and 15 fault-mode negative-control runs |
| MBT registrations | 4 positive, 13 negative (resolution 5, include 3, sandbox 2, load layering 3). The other 2 fault-mode runs (`noCycleCheck`, `includedOverridesIncluder`) stay Quint-only in `negative_control_runs`. |
| Lean targets (product) | 8, with 107 theorems listed in section 5 |
| Benchmarks | 1 CodSpeed case, `config/parse_resolve` |
| Lean targets (tooling) | 2, with 13 theorems |
| Quint specs (tooling) | 2 (`crate_boundary`, `forward_trace`), each with MBT against the real command |
| Fuzz targets | 3 |

Phase 2 adds SRS-CLOD-005 per facade (3 scenarios each) and the `explicitSetupWins` invariant with one negative control (`configOverridesSetup`).
