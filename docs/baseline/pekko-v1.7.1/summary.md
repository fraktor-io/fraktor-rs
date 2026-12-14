# Pekko Fact-Layer Analysis Summary (for fraktor-rs Reimplementation)

English | [日本語](summary.ja.md)

## Baseline tag

- **v1.7.1** (Apache Pekko, cloned with `--depth 1` from `https://github.com/apache/pekko.git`)
- Selection rationale: highest stable `v1.x.x` release tag confirmed via `git ls-remote --tags`. Milestones such as `v1.8.0-M0` and release candidates such as `1.7.1-RC1` were excluded.

## Key figures

| Metric | Value |
|---|---|
| Modules (`pekkoModule` projects) | 39 |
| Module dependency edges (from `dependsOn` in `build.sbt`) | 152 |
| Main source lines / test source lines | 474,887 / 294,382 |
| Test classes (`*Spec`, `*Suite`, `*Test`, `*Tests` files under `src/test`) | 1,262 |
| Test cases (approximate; counting method below) | approx. 7,561 |

Modules with the most test classes: `stream-tests` (254), `actor-tests` (177), `docs` (173, containing documentation code tests that should be distinguished from regular porting targets), `actor-typed-tests` (117), and `remote` (107; `remote` also has one of the largest main source trees at 68,021 lines).

## TestKit usage frequency (all test sources, regex match count including imports)

| Feature | Occurrences |
|---|---|
| `expectMsg` | 2,203 |
| `TestProbe` | 1,756 |
| `expectNoMessage` | 997 |
| `TestKit` (identifier) | 614 |
| `expectMsgType` | 600 |
| `TestLatch` | 221 |
| `within` | 183 |
| `expectMsgPF` | 146 |
| `testActorRef` / `TestActorRef` | 95 |
| `expectMsgAnyOf` | 8 |
| `TestBarrier` | 1 |

Takeaway: the `expectMsg` family (`expectMsg` + `expectMsgPF` + `expectMsgType` + `expectMsgAnyOf` + `expectNoMessage` = 3,954 occurrences) and `TestProbe` dominate usage. **Prioritize `TestProbe` and the `expectMsg` family first for the TestKit foundation**; `TestBarrier` and `expectMsgAnyOf` can wait. `TestProbe` usage concentrates in `actor-typed-tests` (338), `actor-tests` (263), and `persistence-typed-tests` (196).

## Assumption flags (adaptation candidates during porting, occurrences in test sources)

`Thread.sleep` (295), `Random` (111), `eventually` (108), `System.currentTimeMillis` (104), and `System.nanoTime` (91).
By module, these concentrate in `actor-tests` (`Thread.sleep` 79, `nanoTime` 32) and `stream-tests` (`Thread.sleep` 67).

## Analysis methodology

- All figures come from mechanical extraction (`scripts/analyze.py`, rerun via `scripts/run.sh`). No LLM code reading, compilation, or `sbt` execution took place because this VM had no Java or `sbt`, so no cross-check against `sbt projects` ran.
- Modules and dependencies: extracted from `lazy val x = pekkoModule("dir")` blocks in `build.sbt` and known project identifiers appearing inside `.dependsOn(...)` after stripping strings and comments. Dependency scopes (`test`, `optional`, and others) are not separated.
- Test case approximation: sum of regex matches in test class files for `"..." in` (WordSpec), `test("` (FunSuite and typed styles), and `@Test` (JUnit). Helper-generated and programmatically registered tests cannot be counted accurately.
- Test-to-implementation mapping: **import-based approximation only**. Referenced types were collected from `org.apache.pekko.*` imports (excluding `testkit` packages) in test files and matched against `class`, `object`, `trait`, and `enum` declarations in main sources to infer defining modules.

## Approximation limits

- Test-to-implementation coverage is low: only **292 of 1,262** test classes resolved at least one referenced type. Same-package tests (no import needed) and wildcard imports (`org.apache.pekko..._` or `.*`, present in 230 files across the repository) account for most misses.
- Tests under `src/multi-jvm` (present in 8 modules) are counted by file count only and are not analyzed as test classes.
- Test classes whose filenames do not end in `Spec`, `Suite`, `Test`, or `Tests` are not captured.
- `protobuf-v3` (shaded JAR only) and `scala-nightly` (aggregator only) have no source files, so their statistics are zero.
- `within` is not exclusive to TestKit, so the 183 occurrences may include non-TestKit uses.

## Next refinements using SemanticDB / SCIP

1. **Test-to-implementation mapping**: resolve same-package references and wildcard imports to lift coverage from 292/1,262 to a practical level (top priority).
2. **Scope separation for `dependsOn`**: cross-check against `sbt projects` and dependency reports in an `sbt`-capable environment to separate `compile`, `test`, and `optional` scopes.
3. **Semantic analysis of TestKit usage**: go beyond raw counts to map which `expect` calls target which probe, directly informing the Rust TestKit API design.
4. **Inventory of `multi-jvm` tests**: break down to test-class granularity to inform cluster-module porting order.

## Deliverables

- `ledger.yaml`: per-module ledger of dependencies, statistics, test class lists, TestKit usage, and assumption flags (with methodology and limitation notes)
- `module-deps.dot`: module dependency graph (DOT, 152 edges)
- `scripts/analyze.py` and `scripts/run.sh`: rerunnable extraction scripts
