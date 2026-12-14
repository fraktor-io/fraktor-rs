# PROVENANCE: Pekko v1.7.1 Fact-Layer Snapshot

English | [日本語](PROVENANCE.ja.md)

This directory is a frozen snapshot. Do not modify it in place.
When an update is required, create a new snapshot under a new baseline tag or reanalysis and record the replacement as an explicit decision.

## Origin

- Source archive: `fable-input-fraktor-restart.zip` (package created on 2026-11-11 as input to Fable for decision-layer design)
- Archive SHA-256: `985b361710ccd00ba3dd2ec386b49710067b9cb6c9b0983623fd4b77c4e5efba`
- Archive storage location: Muse workspace (`~/workspace/your_files/`). Not tracked in Git.
- Adoption decision for `fraktor-rs`: 2026-11-11 (user adopted the frozen snapshot + PROVENANCE approach)
- Analysis target: Apache Pekko (`https://github.com/apache/pekko.git`), baseline tag **v1.7.1** (highest stable v1.x release; milestones such as `v1.8.0-M0` and RCs excluded)
- Complete analysis artifacts, including rerunnable extraction scripts, live in `~/workspace/fraktor-restart/pekko-analysis/`, with `scripts/analyze.py` as the extractor.

## File mapping and SHA-256

| Name in this directory | Original name in zip | SHA-256 |
|---|---|---|
| `ledger.yaml` | `ledger.yaml` | `f0ab69cb1c7093eeb369cb6a299719f63f09cdf560bf918f8a5a8afad0a401bd` |
| `summary.md` | `summary.md` | `96a552684dd5e209f3bc529fda14dd4755a0f0fccc5d21715fb8250942f57f11` |
| `module-deps.dot` | `module-deps.dot` | `2c7926a4d6403a5f0ee3a877508436f9d5a71d4437efae7696f3cec170e1440d` |
| `brief.md` | `pekko-analysis-brief.md` | `abd680ec742022e1686403e234a94a35f957c9e83d6d90e269bdcb3a32d04808` |
| `cover-memo.md` | `00-cover-memo.md` | `c07b3f076a55a84a7b787175d3e12d5b84e8e1c561aa36dc07119b6170d6833a` |

Note: `brief.md` and `cover-memo.md` were renamed on import without changing their contents.
`cover-memo.md` is a request memo addressed to Fable, not a design document for this repository.
The five requested topics (node granularity, edge definitions, goal slicing, initial vertical slice, and rollups) are tracked separately as design issues, and Fable's responses are stored as proposals under `docs/decisions/`.

## Methodology (summary)

- All data comes from mechanical extraction (regular expressions and source scanning). No LLM code reading was used.
- No compilation or `sbt` execution took place because the analysis environment lacked Java and `sbt`, so no cross-check against `sbt projects` was run.
- Modules and dependencies were extracted from `pekkoModule` definitions and `.dependsOn(...)` calls in `build.sbt` without distinguishing compile, test, or optional scopes.
- Test case counts are approximations based on regex matches for `"..." in`, `test("`, and `@Test`.
- Test-to-implementation mappings are import-based approximations only.

## Key figures

- 39 modules and 152 module dependency edges
- 474,887 lines of main source and 294,382 lines of test source
- 1,262 test classes and approximately 7,561 test cases
- TestKit occurrences: `expectMsg` 2,203, `TestProbe` 1,756, `expectNoMessage` 997, `expectMsgType` 600

## Known limitations (read before using this snapshot)

- Test-to-implementation mapping covers only 292 of 1,262 classes. Same-package references (requiring no imports) and wildcard imports (230 files) account for most misses. Exact resolution via SemanticDB or SCIP remains future work.
- Test case counts are approximate and miss helper-generated or programmatically registered tests.
- The 173 test classes in the `docs` module contain documentation snippets and must be distinguished from regular porting targets.
- Tests under `src/multi-jvm` are counted only by file count, not analyzed as test classes.
- Test classes whose filenames do not end with `Spec`, `Suite`, `Test`, or `Tests` are not captured.

## Role of this snapshot

- This directory holds the **seed of the fact layer**, not the authoritative progress record.
- Authoritative progress lives in the repository ledger (`ledger/`) at test-class granularity.
- Never edit this snapshot directly to record progress.
