<!-- SPDX-License-Identifier: Apache-2.0 -->
# Lightbend `config` v1.4.9 Test Suite and `HOCON.md` Inventory

> **Where the crates live.** The `fraktor-config-*` crates moved to [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) and come from crates.io since version 0.1.0. The paths under `crates/config/` and the `Config*` Lean targets, `config-*` replays, and `config_*` specs and fuzz targets that this page names are in that repository.

This inventory classifies every test case of Lightbend `config` v1.4.9 and every section of its `HOCON.md` for the `fraktor-config-*` family (#974). Each case is in scope for a named Phase 1 slice, deferred to Phase 2 or later, excluded as a non-goal, or not applicable to Rust. Slice IDs (`CFG-NN`) are the planned sub-issues of #974, defined in section 2. In this document, "design" means the [Config architecture](config-hocon-architecture.md), and the [forward-spec plan](config-forward-specs.md) holds the requirement, Quint, and Lean plan per slice.

## 1. Provenance

**Version.** Apache Pekko v2.0.0 declares `"com.typesafe" % "config" % "1.4.9"` (`project/Dependencies.scala:63` at tag `v2.0.0`). The inventory therefore pins Lightbend `config` tag `v1.4.9`. The upstream license is Apache-2.0 (`LICENSE-2.0.txt`). The tag has no `NOTICE` file.

**What was fetched and read.** The following came through the GitHub API at tag `v1.4.9`:

- The repository tree listing, which gave the file names under `config/src/test`.
- `HOCON.md`, for section headings and the normative text quoted by section name in the design.
- `README.md`, for the `CONFIG_FORCE_` override rules and the array-override notes.
- The 23 suites `config/src/test/scala/com/typesafe/config/impl/*Test.scala` and `TestUtils.scala`. These were read by a classification script for test names, for the HOCON string literals inside each test body, and for the API names each body calls.

**What was not read.** No file under `config/src/main` was fetched or read. No JDK or OpenJDK source was consulted. The Java test sources under `config/src/test/java` (`beanconfig/*`, `equiv03/SomethingInEquiv03.java`) were classified by file name only. The root-level `ApiExamples.scala`, `Profiling.scala`, and `Rendering.scala` are examples and benchmarks, not tests, and were classified by name.

**What is copied.** Only test case names and `HOCON.md` section headings appear in fraktor documents. No test body, vector list, or fixture text is copied. Phase 1 tests are written fresh from the behavior each named case checks and link to it by name (design OD-2).

**Method.** A classification script split each suite at its `@Test` annotations. It assigned a default slice per suite, then moved a case to a later slice when the HOCON literals in its body use substitutions (`${`), `+=`, or `include`. It excluded a case when the body calls a non-goal API: class loaders or classpath resources, URLs, `.properties` parsing, `ConfigBeanFactory`, JVM system properties, Java serialization, caches, or `getPeriod`. Per-name overrides corrected the remaining defaults, and every override is reflected in the appendix. The script counts 551 `@Test` cases, the same as `grep -c '@Test'` over the 23 suites. The script is a one-time analysis aid, not a repository check, so it is not committed. Applying the method above to the same tag reproduces the appendix. The class of each case comes from its name and its HOCON literals, so a reviewer who reads a case body may move it between adjacent slices.

## 2. Totals

| Class | Cases | Meaning |
|---|---|---|
| Phase 1 | 352 | Ported as a fresh Rust test in the named slice |
| Deferred | 41 | Phase 2 or later API (design OD-8 and design section 13) |
| Excluded | 140 | Phase 1 non-goal, with the Rust alternative named in section 5 |
| Not applicable | 18 | Tests of JVM-internal mechanics with no observable Rust counterpart |
| **Total** | **551** | |

Slice IDs (`CFG-NN`) name the sub-issues under #974. The table defines them, so the inventory stands on its own. Each ID is replaced by its issue number once the sub-issues exist.

| Phase 1 slice | Cases | Slice |
|---|---|---|
| CFG-01 | 2 | Character classes, path-expression scanning, nesting budget (domain) |
| CFG-02 | 0 | Literal decisions: number shape, escapes, keyword prefixes (domain) |
| CFG-03 | 35 | JSON-compatible parsing, owned config paths, scalar getters |
| CFG-04 | 23 | HOCON core syntax and the `config_parse` fuzz target |
| CFG-05 | 21 | Unquoted and multi-line strings, automatic conversions |
| CFG-06 | 23 | Value concatenation, lists, numerically indexed objects |
| CFG-07 | 8 | Durations and memory sizes |
| CFG-08 | 16 | `with_fallback` and object merging |
| CFG-09 | 0 | Resolution decision logic (domain) |
| CFG-10 | 46 | Substitution resolution core |
| CFG-11 | 50 | Substitutions in merge stacks and concatenations, and the `config_resolve` fuzz target |
| CFG-12 | 42 | Self-referential substitutions |
| CFG-13 | 23 | The `+=` separator, self-referential concatenation, and the CodSpeed case |
| CFG-14 | 0 | Environment decision logic (domain) |
| CFG-15 | 8 | Environment port, fallback, lists, `CONFIG_FORCE_` overrides |
| CFG-16 | 0 | Include decision logic (domain) |
| CFG-17 | 16 | Include processing over the port |
| CFG-18 | 4 | Substitution relativization in included files and the `config_include` fuzz target |
| CFG-19 | 4 | Sandboxed file include resolver and std environment provider (`std`) |
| CFG-20 | 20 | `ConfigFactory` file parsing and load layering |
| CFG-21 | 11 | Rendering and origins |

The four domain slices (CFG-02, CFG-09, CFG-14, CFG-16) carry no upstream case. Their requirements come from `HOCON.md` and from the design's budgets and policies, and Lean proofs verify them.

## 3. Per-suite summary

| Suite | Cases | Phase 1 (slice: cases) | Deferred | Excluded | N/A |
|---|---|---|---|---|---|
| `BadMapTest` | 8 | 0 | 0 | 0 | 8 |
| `ConcatenationTest` | 67 | CFG-06: 19, CFG-11: 27, CFG-13: 20, CFG-21: 1 | 0 | 0 | 0 |
| `ConfParserTest` | 38 | CFG-04: 18, CFG-05: 1, CFG-17: 10 | 2 | 6 | 1 |
| `ConfigBeanFactoryTest` | 23 | 0 | 0 | 23 | 0 |
| `ConfigDocumentParserTest` | 5 | 0 | 0 | 5 | 0 |
| `ConfigDocumentTest` | 30 | 0 | 0 | 30 | 0 |
| `ConfigMemorySizeTest` | 3 | CFG-07: 3 | 0 | 0 | 0 |
| `ConfigNodeTest` | 9 | 0 | 0 | 9 | 0 |
| `ConfigSubstitutionTest` | 98 | CFG-10: 36, CFG-11: 10, CFG-12: 42, CFG-15: 4, CFG-18: 3 | 0 | 3 | 0 |
| `ConfigTest` | 60 | CFG-03: 2, CFG-04: 1, CFG-05: 2, CFG-07: 1, CFG-08: 16, CFG-10: 4, CFG-11: 13, CFG-15: 4, CFG-17: 1, CFG-18: 1, CFG-20: 4, CFG-21: 3 | 2 | 5 | 1 |
| `ConfigValueTest` | 59 | CFG-03: 12, CFG-05: 1, CFG-06: 3, CFG-10: 5, CFG-21: 5 | 15 | 18 | 0 |
| `EquivalentsTest` | 1 | CFG-06: 1 | 0 | 0 | 0 |
| `HttpTest` | 7 | 0 | 0 | 7 | 0 |
| `JsonTest` | 3 | CFG-03: 3 | 0 | 0 | 0 |
| `ParseableReaderTest` | 2 | 0 | 0 | 0 | 2 |
| `PathTest` | 10 | CFG-03: 10 | 0 | 0 | 0 |
| `PropertiesTest` | 10 | 0 | 0 | 10 | 0 |
| `PublicApiTest` | 66 | CFG-03: 4, CFG-04: 2, CFG-10: 1, CFG-17: 5, CFG-20: 16 | 13 | 22 | 3 |
| `TokenTest` | 2 | 0 | 0 | 0 | 2 |
| `TokenizerTest` | 26 | CFG-03: 4, CFG-04: 2, CFG-05: 17, CFG-13: 3 | 0 | 0 | 0 |
| `UnitParserTest` | 5 | CFG-07: 4 | 0 | 1 | 0 |
| `UtilTest` | 10 | CFG-01: 2, CFG-19: 4, CFG-21: 2 | 0 | 1 | 1 |
| `ValidationTest` | 9 | 0 | 9 | 0 | 0 |
| **Total** | **551** | **352** | **41** | **140** | **18** |

## 4. Data-driven assets

The 551 count understates coverage, because several cases iterate over data.

| Asset | Content | Classification |
|---|---|---|
| `TestUtils.scala` lists `invalidJsonInvalidConf`, `validJson`, `validConfInvalidJson` | About 188 parse vectors. `whitespaceVariations` expands each one, and `JsonTest` and `ConfParserTest` replay them. | Re-authored as table-driven fraktor vectors. JSON-valid vectors land in CFG-03, HOCON-only vectors in CFG-04, CFG-05, and CFG-06. Vectors with substitutions move to CFG-10, and vectors with includes move to CFG-17. |
| `resources/equiv01` | 10 HOCON spellings of one JSON document (comments, equals, no commas, no root braces, no whitespace, omitted colons, path keys, properties-style HOCON, substitutions, unquoted) | CFG-06, except `substitutions.conf` in CFG-10. `properties-style.conf` is HOCON syntax, not a `.properties` file, so it stays in scope. |
| `resources/equiv02` | Path keys with unusual whitespace | CFG-04 |
| `resources/equiv03` | Includes across `letters/` and `root/`, mixing `.conf`, `.json`, and `.properties` | CFG-17 and CFG-20 for `.conf` and `.json`. `letters/c.properties` and `letters/numbers/2.properties` are excluded, and the expected document is adjusted for their absence. |
| `resources/equiv04` | Missing optional substitutions | CFG-10 |
| `resources/equiv05` | Triple-quoted strings | CFG-05 |
| `resources/test01` to `test13` and `bom.conf`, `cycle.conf`, `env-variables.conf`, `file-include.conf`, `include-from-list.conf`, `subdir/*` | Fixtures for `ConfigTest` and `PublicApiTest` | Re-authored per case in the slice of the case. `test01.properties` and `onclasspath.conf` are excluded. `test04` (an Akka `reference.conf`) is replaced by the Pekko v2.0.0 `reference.conf` files as large real-world parse fixtures in CFG-20. |
| `resources/beanconfig/*`, `validate-*.conf` | `ConfigBeanFactory` and `checkValid` fixtures | Excluded and deferred with their suites |

`EquivalentsTest` is a single case that walks every `equiv*` directory. The appendix lists it under CFG-06, the slice where most of its directories become passable. The directory-level split above is the porting plan.

## 5. Excluded and deferred groups

| Group | Cases | Reason | Rust alternative |
|---|---|---|---|
| `classpath()`, class loaders, resource heuristics | 14 | No JVM class path | `include_str!` plus `ConfigFactory::register_reference`, and `include file(...)` relative to the includer |
| `url()`, `HttpTest`, URL heuristics | 13 | No network access in a configuration loader, and a security surface | An application fetches text itself and calls `parse_str` |
| `.properties` parsing and mixing | 13 | Not HOCON, Java-specific escaping rules | `CONFIG_FORCE_` overrides for flat key and value input |
| `ConfigBeanFactory` | 23 | Reflection-based binding | Phase 2 or later optional `serde` feature |
| JVM system properties and `config.strategy` | 5 | No system properties in Rust | `LoadOptions` fields (`application_file`, `override_with_env_vars`) |
| Java serialization (including exception serialization) | 24 | Java object streams | `render` to JSON or HOCON text |
| Caches and invalidation (`ConfigFactory.load` caches) | 3 | Global mutable state. `ConfigFactory` in fraktor is an explicit value. | Applications keep the loaded `Config` |
| `getPeriod` / `getTemporal` | 1 | `java.time.Period` has no `core` equivalent | `get_duration` for elapsed time |
| `ConfigDocument`, `ConfigDocumentParser`, `ConfigNode` | 44 | The concrete-syntax editing API is a separate product | Deferred beyond Phase 2 |
| `withOnly`, `without`, `atPath`, `atKey`, `withValue` | 15 | Deferred (design OD-8) | Construct a new document and use `with_fallback` |
| `ConfigValueFactory` value construction (`fromAnyRef`, `fromMap`, path maps) | 13 | Deferred (design OD-8). An internal path-map builder lands in CFG-15 for `CONFIG_FORCE_`. | `parse_str` of generated HOCON |
| `checkValid` (`ValidationTest`) | 9 | Deferred to Phase 2, where facade mappers validate their own keys | Typed mappers in the facade crates |
| `resolveWith` | 2 | Deferred (design OD-8) | `with_fallback` then `resolve` |
| Comment tracking on values (`trackComments*`) | 2 | Deferred with rendering of comments | `render` without comments |

## 6. Adapted cases

These cases are in scope, and the fraktor test replaces a JVM mechanism with the Rust alternative while keeping the behavior under test.

| Case | Upstream mechanism | fraktor test |
|---|---|---|
| `PublicApiTest.missingOverrideFileFails` | `-Dconfig.file` names a missing file | `LoadOptions::application_file` naming a missing file fails |
| `PublicApiTest.noSystemVariables` | System properties not mixed in by default | `CONFIG_FORCE_` variables ignored unless enabled |
| `PublicApiTest.loadEnvironmentVariablesOverridesIfConfigured` | `-Dconfig.override_with_env_vars=true` | `LoadOptions::override_with_env_vars(true)` |
| `PublicApiTest.includersAreUsedWithFiles`, `includersAreUsedRecursivelyWithFiles`, `fullIncluderUsed` | Custom `ConfigIncluder` | Custom `IncludeResolver` implementation |
| `ConfParserTest.acceptBOMStartingFile` | Classpath resource with a byte-order mark | The same bytes passed to `parse_str` |
| `ConfigTest.test04LoadAkkaReference`, `test05LoadPlayApplicationConf` | Large real-world files from the classpath | Pekko v2.0.0 `reference.conf` files parsed from disk |
| `PathTest.*` | `com.typesafe.config.impl.Path` | The kernel's owned `ConfigPath` type. CFG-01 covers the zero-alloc scanner underneath it. |

## 7. `HOCON.md` section map

| Section | Phase 1 | Slice | Note |
|---|---|---|---|
| Goals / Background, Definitions | n/a | | Informative |
| Unchanged from JSON | yes | CFG-02, CFG-03 | |
| Comments | yes | CFG-04 | |
| Omit root braces | yes | CFG-04 | |
| Key-value separator | yes | CFG-04 | |
| Commas | yes | CFG-04 | |
| Whitespace | yes | CFG-01 (classes), CFG-04 | `Zs`, `Zl`, `Zp`, the byte-order mark, and 0x09 to 0x0D plus 0x1C to 0x1F, held as a table in the domain |
| Duplicate keys and object merging | yes | CFG-04, CFG-08 | |
| Unquoted strings | yes | CFG-02 (start and stop rules), CFG-05 | |
| Multi-line strings | yes | CFG-05 | |
| Value concatenation (string, array and object) | yes | CFG-06, CFG-11 | |
| Note: Concatenation with whitespace and substitutions | yes | CFG-11 | |
| Note: Arrays without commas or newlines | yes | CFG-06 | |
| Path expressions | yes | CFG-01, CFG-03, CFG-04 | |
| Paths as keys | yes | CFG-04 | |
| Substitutions | yes | CFG-10 | |
| Self-Referential Substitutions, Examples of Self-Referential Substitutions | yes | CFG-12 | |
| The `+=` field separator | yes | CFG-13 | design OD-5 |
| List values from environment variables | yes | CFG-14, CFG-15 | design OD-4 |
| Include syntax | partial | CFG-17 | `file()` and heuristic forms. `classpath()` and `url()` excluded. |
| Include semantics: merging | yes | CFG-17 | |
| Include semantics: substitution | yes | CFG-18 | |
| Include semantics: missing files and required files | yes | CFG-17, CFG-20 | design OD-6 |
| Include semantics: file formats and extensions | partial | CFG-19, CFG-20 | `.json` and `.conf` only |
| Include semantics: locating resources | partial | CFG-19, CFG-20 | Files relative to the includer. Classpath and URL rules excluded. |
| Conversion of numerically-indexed objects to arrays | yes | CFG-06 | design OD-7 |
| MIME Type | n/a | | No network loading |
| API Recommendations: Automatic type conversions | yes | CFG-05 | |
| Units format | yes | CFG-07 | |
| Duration format | yes | CFG-07 | design OD-10, OD-11 |
| Period Format | no | | Excluded (`java.time.Period`) |
| Size in bytes format | yes | CFG-07 | |
| Config object merging and file merging | yes | CFG-08 | |
| Java properties mapping | no | | Excluded |
| Conventional configuration files for JVM apps | adapted | CFG-20 | `application.conf` and `application.json` plus registered references |
| Conventional override by system properties | no | | Excluded, replaced by the `CONFIG_FORCE_` opt-in |
| Substitution fallback to environment variables | yes | CFG-15 | |
| hyphen-separated vs. camelCase | yes | Phase 2 | Fraktor keys use hyphens, as Pekko does |
| Note on Java properties similarity | n/a | | Informative |
| Note on Windows and case sensitivity of environment variables | yes | CFG-19 | Case-sensitive lookup on every platform |

`README.md` "Optional system or env variable overrides" (the `CONFIG_FORCE_` rules) maps to CFG-14 (mangling in the domain), CFG-15 (overrides built from an `EnvProvider`), and CFG-20 (the opt-in in `ConfigFactory`).

## 8. Behavior the JDK defines upstream

Upstream delegates some behavior to the JDK. fraktor specifies it from `HOCON.md` and the Rust standard library only, and records any observable difference.

| Behavior | fraktor rule | Difference risk |
|---|---|---|
| Number syntax | JSON number grammar from `HOCON.md`, decided by the domain's number-shape scanner. Integers become `i64`, and other numbers become `f64` through `core::str::parse`. | None for JSON-grammar numbers |
| Unit-name letters | `HOCON.md` says Unicode `L*`. `core` has no general-category API, so the domain treats any non-ASCII letter as part of an unknown unit. | Only the wording of the error differs. Every valid unit name is ASCII. |
| Whitespace | The code points `HOCON.md` "Whitespace" lists (`Zs`, `Zl`, `Zp`, the byte-order mark, 0x09 to 0x0D, 0x1C to 0x1F), held as a table in `CharClass` | None |
| Fractions in units | Exact decimal with truncation toward zero (design OD-11) | Values that need more than double precision may differ in the last unit |
| Environment encoding | `std::env::var_os`. Non-UTF-8 values are an error. | Upstream receives a Java string and never sees invalid encoding |

## 9. Per-case classification

Generated by the classification script. Each row lists the cases of one class in a suite.

#### `BadMapTest.scala` (8)

| Class | Cases |
|---|---|
| NA (8) | `copyingPut`, `retrieveOldElement`, `putOverride`, `notFound`, `putMany`, `putSameHash`, `putSameHashModLength`, `negativeEntryHash` |

#### `ConcatenationTest.scala` (67)

| Class | Cases |
|---|---|
| CFG-06 (19) | `noObjectsInStringConcat`, `noObjectConcatWithNull`, `noArraysInStringConcat`, `noSubstitutionsListConcat`, `noSubstitutionsListConcatCannotSpanLines`, `listConcatCanSpanLinesInsideBrackets`, `noSubstitutionsObjectConcat`, `objectConcatMergeOrder`, `noSubstitutionsObjectConcatCannotSpanLines`, `objectConcatCanSpanLinesInsideBraces`, `stringConcatInsideArrayValue`, `stringNonConcatInsideArrayValue`, `objectConcatInsideArrayValue`, `objectNonConcatInsideArrayValue`, `listConcatInsideArrayValue`, `listNonConcatInsideArrayValue`, `stringConcatsAreKeys`, `objectsAreNotKeys`, `arraysAreNotKeys` |
| CFG-11 (27) | `noSubstitutionsStringConcat`, `trivialStringConcat`, `twoSubstitutionsStringConcat`, `stringConcatCannotSpanLines`, `noObjectsSubstitutedInStringConcat`, `noArraysSubstitutedInStringConcat`, `listConcatWithSubstitutions`, `objectConcatWithSubstitutions`, `arrayConcatenationAsPartOfDelayedMerge`, `arrayConcatenationInDoubleNestedDelayedMerge2`, `arrayConcatenationInTripleNestedDelayedMerge`, `concatUndefinedSubstitutionWithString`, `concatDefinedOptionalSubstitutionWithString`, `concatUndefinedSubstitutionWithArray`, `concatDefinedOptionalSubstitutionWithArray`, `concatUndefinedSubstitutionWithObject`, `concatDefinedOptionalSubstitutionWithObject`, `concatTwoUndefinedSubstitutions`, `concatSeveralUndefinedSubstitutions`, `concatTwoUndefinedSubstitutionsWithASpace`, `concatTwoDefinedSubstitutionsWithASpace`, `concatTwoUndefinedSubstitutionsWithEmptyString`, `concatSubstitutionsThatAreObjectsWithNoSpace`, `concatSubstitutionsThatAreObjectsWithSpace`, `concatSubstitutionsThatAreListsWithSpace`, `concatSubstitutionsThatAreObjectsWithQuotedSpace`, `concatSubstitutionsThatAreListsWithQuotedSpace` |
| CFG-13 (20) | `listConcatSelfReferential`, `objectConcatSelfReferential`, `objectConcatSelfReferentialOverride`, `emptyArrayPlusEquals`, `missingArrayPlusEquals`, `shortArrayPlusEquals`, `numberPlusEquals`, `stringPlusEquals`, `objectPlusEquals`, `plusEqualsNestedPath`, `plusEqualsNestedObjects`, `plusEqualsSingleNestedObject`, `substitutionPlusEqualsSubstitution`, `plusEqualsMultipleTimes`, `plusEqualsMultipleTimesNested`, `plusEqualsAnObjectMultipleTimes`, `plusEqualsAnObjectMultipleTimesNested`, `plusEqualsMultipleTimesNestedInArray`, `plusEqualsMultipleTimesNestedInPlusEquals`, `arrayConcatenationInDoubleNestedDelayedMerge` |
| CFG-21 (1) | `renderArrayConcatenationRoundTrip` |

#### `ConfParserTest.scala` (38)

| Class | Cases |
|---|---|
| CFG-04 (18) | `invalidConfThrows`, `validConfWorks`, `pathParsing`, `duplicateKeyLastWins`, `duplicateKeyObjectsMerged`, `duplicateKeyObjectsMergedRecursively`, `duplicateKeyObjectsMergedRecursivelyDeeper`, `duplicateKeyObjectNullObject`, `duplicateKeyObjectNumberObject`, `impliedCommaHandling`, `keysWithSlash`, `lineNumbersInErrors`, `acceptBOMStartingFile`, `acceptBOMStartOfStringConfig`, `acceptBOMInStringValue`, `acceptBOMWhitespace`, `valuesAfterSeparatorNewlineHaveCorrectOriginLine`, `acceptMultiPeriodNumericPath` |
| CFG-05 (1) | `valuesAfterMultilineStringHaveCorrectOriginLine` |
| CFG-17 (10) | `includeFile`, `includeFileWithExtension`, `includeFileWhitespaceInsideParens`, `includeFileNoWhitespaceOutsideParens`, `includeFileNotQuoted`, `includeFileNotQuotedAndSpecialChar`, `includeFileUnclosedParens`, `includeRequiredMissing`, `includeRequiredFoundButNestedIncludeMissing`, `includeRequiredFound` |
| DEFER:comment-tracking (2) | `trackCommentsForSingleField`, `trackCommentsForMultipleFields` |
| EXCL:classpath (1) | `includeResources` |
| EXCL:url (5) | `includeURLBasename`, `includeURLWithExtension`, `includeURLInvalid`, `includeURLHeuristically`, `includeURLBasenameHeuristically` |
| NA (1) | `toStringForParseablesWorks` |

#### `ConfigBeanFactoryTest.scala` (23)

| Class | Cases |
|---|---|
| EXCL:bean (23) | `testToCamelCase`, `testCreate`, `testValidation`, `testCreateBool`, `testCreateString`, `testCreateAllowsUnknownConfigKeysByDefault`, `testCreateFailsOnUnknownConfigKeysWhenNotAllowed`, `testCreateEnum`, `testCreateNumber`, `testCreateList`, `testCreateSet`, `testCreateDuration`, `testCreateBytes`, `testPreferCamelNames`, `testValues`, `testOptionalProperties`, `testNotAnOptionalProperty`, `testNotABeanField`, `testNotAnEnumField`, `testUnsupportedListElement`, `testUnsupportedMapKey`, `testUnsupportedMapValue`, `testDifferentFieldNameFromAccessors` |

#### `ConfigDocumentParserTest.scala` (5)

| Class | Cases |
|---|---|
| EXCL:config-document (5) | `parseSuccess`, `parseJSONFailures`, `parseSingleValues`, `parseSingleValuesFailures`, `parseEmptyDocument` |

#### `ConfigDocumentTest.scala` (30)

| Class | Cases |
|---|---|
| EXCL:config-document (30) | `configDocumentReplace`, `configDocumentMultiElementDuplicatesRemoved`, `configDocumentSetNewValueBraceRoot`, `configDocumentSetNewValueNoBraces`, `configDocumentSetNewValueMultiLevelConf`, `configDocumentSetNewValueMultiLevelJson`, `configDocumentSetNewConfigValue`, `configDocumentHasValue`, `configDocumentRemoveValue`, `configDocumentRemoveValueJSON`, `configDocumentRemoveMultiple`, `configDocumentRemoveOverridden`, `configDocumentRemoveNested`, `configDocumentArrayFailures`, `configDocumentJSONReplaceFailure`, `configDocumentJSONReplaceWithConcatenationFailure`, `configDocumentFileParse`, `configDocumentReaderParse`, `configDocumentIndentationSingleLineObject`, `configDocumentIndentationMultiLineObject`, `configDocumentIndentationNested`, `configDocumentIndentationEmptyObject`, `configDocumentIndentationMultiLineValue`, `configDocumentIndentationMultiLineValueSingleLineObject`, `configDocumentIndentationSingleLineObjectContainingMultiLineValue`, `configDocumentIndentationReplacingWithMultiLineValue`, `configDocumentIndentationValueWithInclude`, `configDocumentIndentationBasedOnIncludeNode`, `configDocumentEmptyTest`, `configDocumentConfigObjectInsertion` |

#### `ConfigMemorySizeTest.scala` (3)

| Class | Cases |
|---|---|
| CFG-07 (3) | `testEquals`, `testToUnits`, `testGetBytes` |

#### `ConfigNodeTest.scala` (9)

| Class | Cases |
|---|---|
| EXCL:config-document (9) | `createBasicConfigNode`, `createConfigNodeSetting`, `pathNodeSubpath`, `createConfigNodeSimpleValue`, `createConfigNodeField`, `replaceNodes`, `removeDuplicates`, `addNonExistentPaths`, `replaceNestedNodes` |

#### `ConfigSubstitutionTest.scala` (98)

| Class | Cases |
|---|---|
| CFG-10 (36) | `resolveTrivialKey`, `resolveTrivialPath`, `resolveInt`, `resolveBool`, `resolveNull`, `resolveString`, `resolveDouble`, `resolveMissingThrows`, `resolveIntInString`, `resolveNullInString`, `resolveMissingInString`, `resolveBoolInString`, `resolveStringInString`, `resolveDoubleInString`, `missingInArray`, `missingInObject`, `chainSubstitutions`, `substitutionsLookForward`, `throwOnIncrediblyTrivialCycle`, `throwOnCycles`, `throwOnOptionalReferenceToNonOptionalCycle`, `optionalLinkCyclesActLikeUndefined`, `throwOnTwoKeyCycle`, `throwOnFourKeyCycle`, `resolveObject`, `avoidSideEffectCycles`, `ignoreHiddenUndefinedSubst`, `objectDoesNotHideUndefinedSubst`, `ignoreHiddenCircularSubst`, `complexResolve`, `optionalOverrideNotProvided`, `optionalOverrideProvided`, `optionalOverrideOfObjectNotProvided`, `optionalOverrideOfObjectProvided`, `optionalVanishesFromArray`, `optionalUsedInArray` |
| CFG-11 (10) | `avoidDelayedMergeObjectResolveProblem1`, `avoidDelayedMergeObjectResolveProblem2`, `avoidDelayedMergeObjectResolveProblem3`, `avoidDelayedMergeObjectResolveProblem4`, `avoidDelayedMergeObjectResolveProblem5`, `avoidDelayedMergeObjectResolveProblem6`, `fetchKnownValueFromDelayedMergeObject`, `failToFetchFromDelayedMergeObjectNeedsFullResolve`, `resolveDelayedMergeObjectEmbrace`, `resolvePlainObjectEmbrace` |
| CFG-12 (42) | `substSelfReference`, `substSelfReferenceUndefined`, `substSelfReferenceOptional`, `substSelfReferenceAlongPath`, `substSelfReferenceAlongLongerPath`, `substSelfReferenceAlongPathMoreComplex`, `substSelfReferenceIndirect`, `substSelfReferenceDoubleIndirect`, `substSelfReferenceIndirectStackCycle`, `substSelfReferenceObject`, `substSelfReferenceObjectAlongPath`, `substSelfReferenceInConcat`, `substSelfReferenceIndirectInConcat`, `substOptionalSelfReferenceInConcat`, `substOptionalIndirectSelfReferenceInConcat`, `substTwoOptionalSelfReferencesInConcat`, `substTwoOptionalSelfReferencesInConcatWithPriorValue`, `substSelfReferenceMiddleOfStack`, `substSelfReferenceObjectMiddleOfStack`, `substOptionalSelfReferenceMiddleOfStack`, `substSelfReferenceBottomOfStack`, `substOptionalSelfReferenceBottomOfStack`, `substSelfReferenceTopOfStack`, `substOptionalSelfReferenceTopOfStack`, `substSelfReferenceAlongAPath`, `substSelfReferenceAlongAPathInsideObject`, `substInChildFieldNotASelfReference1`, `substInChildFieldNotASelfReference2`, `substInChildFieldNotASelfReference3`, `substInChildFieldNotASelfReference4`, `substInChildFieldNotASelfReference5`, `mutuallyReferringNotASelfReference`, `substSelfReferenceMultipleTimes`, `substSelfReferenceInConcatMultipleTimes`, `substSelfReferenceInArray`, `substSelfReferenceInObject`, `selfReferentialObjectNotAffectedByOverriding`, `substitutionHiddenByObjectFromSubstitutionIsNotEvaluated`, `substitutionHiddenByLiteralNonObjectIsNotEvaluated`, `substitutionInsideObjectHiddenByLiteralNonObjectIsNotEvaluated`, `substitutionInsideObjectHiddenByNonObjectFromSubstitutionIsNotEvaluated`, `partiallyShadowedObjectWithInnerDelayedMergeResolves` |
| CFG-15 (4) | `resolveListFromEnvVars`, `fallbackToEnv`, `noFallbackToEnvIfValuesAreNull`, `throwWhenEnvNotFound` |
| CFG-18 (3) | `useRelativeToSameFileWhenRelativized`, `useRelativeToRootWhenRelativized`, `fallbackToEnvWhenRelativized` |
| EXCL:java-serialization (1) | `doNotSerializeUnresolvedObject` |
| EXCL:sysprops (2) | `resolveListFromSystemProps`, `overrideWithSystemProps` |

#### `ConfigTest.scala` (60)

| Class | Cases |
|---|---|
| CFG-03 (2) | `integerRangeChecks`, `test01Exceptions` |
| CFG-04 (1) | `test02UseWeirdPathsWithConfigObject` |
| CFG-05 (2) | `test01Conversions`, `test01EntrySet` |
| CFG-07 (1) | `test01Getting` |
| CFG-08 (16) | `mergeTrivial`, `mergeEmpty`, `mergeOne`, `mergeOverride`, `mergeN`, `mergeOverrideN`, `mergeNested`, `mergeWithEmpty`, `mergeOverrideObjectAndPrimitive`, `mergeObjectThenPrimitiveThenObject`, `mergePrimitiveThenObjectThenPrimitive`, `ignoredMergesDoNothing`, `testNoMergeAcrossArray`, `testNoMergeLists`, `testListsWithFallback`, `test06Merge` |
| CFG-10 (4) | `test02SubstitutionsWithWeirdPaths`, `isResolvedWorks`, `allowUnresolvedDoesAllowUnresolvedArrayElements`, `allowUnresolvedDoesAllowUnresolved` |
| CFG-11 (13) | `mergeOverrideObjectAndSubstitution`, `mergeObjectThenSubstitutionThenObject`, `mergeSubstitutionThenObjectThenSubstitution`, `mergeSubstitutedValues`, `mergeObjectWithSubstituted`, `mergeHidesCycles`, `mergeWithObjectInFrontKeepsCycles`, `mergeSeriesOfSubstitutions`, `mergePrimitiveAndTwoSubstitutions`, `mergeObjectAndTwoSubstitutions`, `mergeObjectSubstitutionObjectSubstitution`, `testNoMergeAcrossUnresolvedArray`, `test09DelayedMerge` |
| CFG-15 (4) | `testEnvVariablesNameMangling`, `envVariableListExpansion`, `envVariableListExpansionAppend`, `envVariableListExpansionRequiredUndefined` |
| CFG-17 (1) | `test03Includes` |
| CFG-18 (1) | `test10DelayedMergeRelativizing` |
| CFG-20 (4) | `test04LoadAkkaReference`, `test05LoadPlayApplicationConf`, `test07IncludingResourcesFromFiles`, `testLoadWithEnvSubstitutions` |
| CFG-21 (3) | `test01Origins`, `renderRoundTrip`, `renderShowEnvVariableValues` |
| DEFER:resolveWith (2) | `resolveWithWorks`, `resolveFallback` |
| EXCL:classpath (1) | `test08IncludingSlashPrefixedResources` |
| EXCL:java-serialization (2) | `test01Serializable`, `serializeRoundTrip` |
| EXCL:properties (1) | `test01MergingOtherFormats` |
| EXCL:sysprops (1) | `test01SystemFallbacks` |
| NA (1) | `test01ToString` |

#### `ConfigValueTest.scala` (59)

| Class | Cases |
|---|---|
| CFG-03 (12) | `configOriginEquality`, `configIntEquality`, `configLongEquality`, `configIntAndLongEquality`, `configDoubleEquality`, `configIntAndDoubleEquality`, `configObjectEquality`, `configListEquality`, `valuesToString`, `roundTripNumbersThroughString`, `hasPathWorks`, `newNumberWorks` |
| CFG-05 (1) | `automaticBooleanConversions` |
| CFG-06 (3) | `configObjectUnwraps`, `configObjectImplementsMap`, `configListImplementsList` |
| CFG-10 (5) | `configReferenceEquality`, `configConcatenationEquality`, `configDelayedMergeEquality`, `configDelayedMergeObjectEquality`, `notResolvedThrown` |
| CFG-21 (5) | `mergeOriginsWorks`, `configOriginFileAndLine`, `renderWithNewlinesInDescription`, `renderSorting`, `renderList` |
| DEFER:path-editing (15) | `withOnly`, `withOnlyInvolvingUnresolved`, `without`, `withoutInvolvingUnresolved`, `atPathWorksOneElement`, `atPathWorksTwoElements`, `atPathWorksFourElements`, `atKeyWorks`, `withValueDepth1FromEmpty`, `withValueDepth2FromEmpty`, `withValueDepth3FromEmpty`, `withValueDepth1OverwritesExisting`, `withValueDepth2OverwritesExisting`, `withValueInsideExistingObject`, `withValueBuildComplexConfig` |
| EXCL:java-serialization (18) | `configOriginNotSerializable`, `configIntSerializable`, `configLongSerializable`, `configDoubleSerializable`, `configNullSerializable`, `configBooleanSerializable`, `configStringSerializable`, `java6ConfigObjectSerializable`, `java6ConfigConfigSerializable`, `configObjectSerializable`, `configConfigSerializable`, `configConfigCustomSerializable`, `configListSerializable`, `configReferenceNotSerializable`, `configConcatenationNotSerializable`, `configDelayedMergeNotSerializable`, `configDelayedMergeObjectNotSerializable`, `configOriginsInSerialization` |

#### `EquivalentsTest.scala` (1)

| Class | Cases |
|---|---|
| CFG-06 (1) | `testEquivalents` |

#### `HttpTest.scala` (7)

| Class | Cases |
|---|---|
| EXCL:url (7) | `parseEmpty`, `parseFooIs42`, `notFoundThrowsIO`, `internalErrorThrowsBroken`, `notFoundDoesNotThrowIfAllowingMissing`, `internalErrorThrowsEvenIfAllowingMissing`, `relativeInclude` |

#### `JsonTest.scala` (3)

| Class | Cases |
|---|---|
| CFG-03 (3) | `invalidJsonThrows`, `validJsonWorks`, `renderingJsonStrings` |

#### `ParseableReaderTest.scala` (2)

| Class | Cases |
|---|---|
| NA (2) | `parse`, `parseIncorrectFormat` |

#### `PathTest.scala` (10)

| Class | Cases |
|---|---|
| CFG-03 (10) | `pathEquality`, `pathToString`, `pathRender`, `pathFromPathList`, `pathPrepend`, `pathLength`, `pathParent`, `pathLast`, `pathStartsWith`, `pathsAreInvalid` |

#### `PropertiesTest.scala` (10)

| Class | Cases |
|---|---|
| EXCL:properties (10) | `pathSplitting`, `pathObjectCreating`, `funkyPathsInProperties`, `objectsWinOverStrings`, `makeListWithNumericKeys`, `makeListWithNumericKeysWithGaps`, `makeListWithNumericKeysWithNoise`, `noNumericKeysAsListFails`, `makeListWithNumericKeysAndMerge`, `skipNonStringsInProperties` |

#### `PublicApiTest.scala` (66)

| Class | Cases |
|---|---|
| CFG-03 (4) | `emptyConfigs`, `stringParsing`, `hasPathOrNullWorks`, `getIsNullWorks` |
| CFG-04 (2) | `splitAndJoinPath`, `quoteString` |
| CFG-10 (1) | `canUseSomeValuesWithoutResolving` |
| CFG-17 (5) | `defaultParseOptions`, `includersAreUsedRecursivelyWithString`, `fullIncluderUsed`, `detectIncludeCycle`, `detectIncludeFromList` |
| CFG-20 (16) | `basicLoadAndGet`, `noSystemVariables`, `canLimitLoadToJson`, `canLimitLoadToConf`, `allowMissing`, `allowMissingFileAnySyntax`, `allowMissingResourcesAnySyntax`, `includesCanBeMissingThoughFileCannot`, `includersAreUsedWithFiles`, `includersAreUsedRecursivelyWithFiles`, `anySyntax`, `loadEnvironmentVariablesOverridesIfConfigured`, `missingOverrideFileFails`, `fileIncludeStatements`, `applicationConfCanOverrideReferenceConf`, `referenceConfMustResolveIndependently` |
| DEFER:value-construction (13) | `fromJavaBoolean`, `fromJavaNull`, `fromJavaNumbers`, `fromJavaString`, `fromJavaMap`, `fromJavaCollection`, `fromConfigMemorySize`, `fromDuration`, `fromExistingConfigValue`, `fromExistingJavaListOfConfigValue`, `roundTripUnwrap`, `fromJavaPathMap`, `brokenPathMap` |
| EXCL:caches (3) | `invalidateCaches`, `invalidateReferenceConfig`, `invalidateFullConfig` |
| EXCL:classpath (12) | `includersAreUsedWithClasspath`, `includersAreUsedRecursivelyWithClasspath`, `includersAreUsedRecursivelyWithClasspathRelativeResource`, `resourceFromAnotherClasspath`, `multipleResourcesUsed`, `usesContextClassLoaderForReferenceConf`, `usesContextClassLoaderForApplicationConf`, `usesSuppliedClassLoaderForReferenceConf`, `usesSuppliedClassLoaderForApplicationConf`, `cachedDefaultConfig`, `cachedReferenceConfig`, `heuristicIncludeChecksClasspath` |
| EXCL:java-serialization (3) | `exceptionSerializable`, `exceptionSerializableWithNullOrigin`, `exceptionSerializableWithWrongType` |
| EXCL:properties (1) | `canLimitLoadToProperties` |
| EXCL:sysprops (2) | `supportsConfigLoadingStrategyAlteration`, `missingOverrideResourceFails` |
| EXCL:url (1) | `includersAreUsedRecursivelyWithURL` |
| NA (3) | `fullIncluderNotUsedWithoutNewSyntax`, `nonFullIncluderSurvivesNewStyleIncludes`, `readerParsing` |

#### `TokenTest.scala` (2)

| Class | Cases |
|---|---|
| NA (2) | `tokenEquality`, `tokenToString` |

#### `TokenizerTest.scala` (26)

| Class | Cases |
|---|---|
| CFG-03 (4) | `tokenizeEmptyString`, `tokenizeNewlines`, `tokenizerUnescapeStrings`, `tokenizerParseNumbers` |
| CFG-04 (2) | `commentsHandledInVariousContexts`, `tokenizeReservedChars` |
| CFG-05 (17) | `tokenizeTrueAndUnquotedText`, `tokenizeFalseAndUnquotedText`, `tokenizeNullAndUnquotedText`, `tokenizeUnquotedTextContainingRoundBrace`, `tokenizeUnquotedTextContainingTrue`, `tokenizeUnquotedTextContainingSpaceTrue`, `tokenizeTrueAndSpaceAndUnquotedText`, `tokenizeUnquotedTextContainingSlash`, `tokenizeUnquotedTextKeepsSpaces`, `tokenizeUnquotedTextKeepsInternalSpaces`, `tokenizeMixedUnquotedQuoted`, `tokenizerReturnsProblemOnInvalidStrings`, `tokenizerEmptyTripleQuoted`, `tokenizerTrivialTripleQuoted`, `tokenizerNoEscapesInTripleQuoted`, `tokenizerTrailingQuotesInTripleQuoted`, `tokenizerNewlineInTripleQuoted` |
| CFG-13 (3) | `tokenizeAllTypesNoSpaces`, `tokenizeAllTypesWithSingleSpaces`, `tokenizeAllTypesWithMultipleSpaces` |

#### `UnitParserTest.scala` (5)

| Class | Cases |
|---|---|
| CFG-07 (4) | `parseDuration`, `parseOneDayAsMilliseconds`, `parseMemorySizeInBytes`, `parseHugeMemorySizes` |
| EXCL:period (1) | `parsePeriod` |

#### `UtilTest.scala` (10)

| Class | Cases |
|---|---|
| CFG-01 (2) | `unicodeTrimSupplementaryChars`, `definitionOfWhitespace` |
| CFG-19 (4) | `syntaxFromExtensionConf`, `syntaxFromExtensionJson`, `syntaxFromExtensionUnknown`, `syntaxFromExtensionNull` |
| CFG-21 (2) | `renderJsonString`, `renderUnquotedIfPossible` |
| EXCL:properties (1) | `syntaxFromExtensionProperties` |
| NA (1) | `equalsThatHandlesNull` |

#### `ValidationTest.scala` (9)

| Class | Cases |
|---|---|
| DEFER:checkValid (9) | `validation`, `validationWithRoot`, `validationCatchesUnresolved`, `validationCatchesListOverriddenWithNumber`, `validationCatchesListOverriddenWithDifferentList`, `validationFailedSerializable`, `validationAllowsListOverriddenWithSameTypeList`, `validationCatchesListOverriddenWithNoIndexesObject`, `validationAllowsListOverriddenWithIndexedObject` |
