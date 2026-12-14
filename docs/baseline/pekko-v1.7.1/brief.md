# Rigorous Pekko Analysis: Tools and Procedure (Input to Fable)

English | [日本語](brief.ja.md)

Goal: build the **fact layer** of the implementation strategy graph model for reimplementing `fraktor-rs`.
Analyze the Pekko codebase mechanically and reproducibly to produce raw materials for the ledger and dependency graph.
The graph's decision layer (granularity, goal splitting, and ordering policy) is designed separately on top of these results.

## Decisions required up front

- **Fix the baseline tag**: pick a single Apache Pekko version tag as the porting target. If this shifts, the entire ledger shifts.
- **Target scope**: decide whether to cover all modules or start with the core (`actor`, `testkit`, and related modules).

## Tools

| Tool | Role | Output |
|---|---|---|
| `sbt` (+ `sbt-dependency-graph`) | Module structure extraction | Project list and declared module dependency graph |
| SemanticDB (`scalac` plugin) | Semantic metadata generation | Compiler-accurate definitions, references, and types for reference analysis |
| SCIP + `scip-java` | Reference graph construction | SCIP index from SemanticDB for mechanical symbol-level definition and reference traversal. Supports `sbt`. Auto-indexing covers Scala 2.13 only (sufficient since Pekko centers on 2.13; read SemanticDB directly for Scala 3). |
| Scalafix (custom rules) | Semantic extraction | Rules executed on SemanticDB as a replacement for ad-hoc grep. The extraction logic itself becomes a rerunnable asset. |
| `sbt` test discovery + source scanning | Test inventory | Test class list, test case counts, and sizes |

Note: reverse-engineering tools such as REA (`morluto/rea`) do not apply here. Those target closed-source codebases, whereas here the source is available and deterministic extraction is required.

## Procedure

1. **Fetch and build at the baseline tag**: clone Pekko at the fixed tag and compile with SemanticDB generation enabled, including test sources.
2. **Extract module dependencies**: export the project list and dependencies from `sbt` to build the module dependency graph.
3. **Inventory tests**: tally test classes, test case counts, and line counts per module.
4. **Extract the reference graph**: query the SCIP index to map each test class to its referenced implementation symbols and produce a test-to-implementation table.
5. **Tally TestKit usage**: run Scalafix rules or scans to count which tests use which TestKit features (`TestProbe`, `expectMsg` family, latches, and similar utilities). These frequencies set the implementation priority for the TestKit foundation.
6. **Detect assumption flags**: mark tests with time dependencies, threading assumptions, or randomness that require adaptation during porting (preparation for triage).
7. **Format into the ledger**: write extracted data into YAML or JSON ledger files. Script the entire analysis so changing the baseline tag regenerates the ledger.
8. **Generate graph views**: emit DOT files from the ledger to inspect dependencies and progress visually. The ledger is authoritative; the graph is a view.

## Candidate ledger nodes

- Modules
- Test classes (owning module, test case count, size)
- Referenced implementation symbols and modules (implementation dependencies)
- Required TestKit features (test infrastructure dependencies)
- Assumption flags (time dependence and similar traits)
- Status (`unported`, `red`, `green`, `do_not_port`), updated during execution

## What this analysis cannot capture (owned by Fable and humans in the decision layer)

- Strength of runtime semantics such as ordering guarantees, and the underlying intent of each test
- Final `do_not_port` decisions (recorded with rationale in the ledger)
- Node granularity, goal slicing, execution ordering policy, and pass-rate rollup definitions
