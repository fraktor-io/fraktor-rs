# Request Memo to Fable: Implementation Strategy Graph Model for Reimplementing fraktor-rs

English | [日本語](cover-memo.ja.md)

## Background

- Reimplement `fraktor-rs` (the Rust port of Apache Pekko) from scratch using the Pekko test suite as the authoritative specification.
- The prior `fraktor-rs` effort led with specification documents, which turned unverified existing code and prose into an informal test harness with poor token efficiency. This restart inverts that flow.
- The factory assumes TAKT: `director` (resident supervisor) to `manager` (per-repository goal owner) to `takt run` (task execution line). Slice goals along module boundaries to avoid merge conflicts.

## Included artifacts (fact layer: treat as fixed facts)

- `pekko-analysis-brief.md`: analysis tools, procedure, and the split between fact layer and decision layer
- `summary.md`: Pekko analysis summary (baseline tag `v1.7.1`, 39 modules, 152 dependency edges, 1,262 test classes, approximately 7,561 test cases)
- `ledger.yaml`: ledger mapping each module to its dependencies, source and test statistics, test class list, TestKit usage, and assumption flags
- `module-deps.dot`: module dependency graph

## Known limitations of the fact layer (account for these as assumptions)

- Test-to-implementation mapping is import-based and covers only 292 of 1,262 classes, mainly due to same-package references and wildcard imports. Exact resolution with SemanticDB and SCIP remains future work.
- Test case counts are regex-based approximations.
- The 173 test classes in the `docs` module contain documentation snippets and must be distinguished as porting targets.

## Requested scope (decision layer only)

1. **Node granularity**: define what constitutes a node in the graph model (module, test class, or test class group). A goal is a subset of nodes.
2. **Edge types**: distinguish implementation dependencies, test infrastructure dependencies (TestKit features), and semantic dependencies, and specify how each affects scheduling.
3. **Goal slicing**: define the splitting policy for goals handed to `manager`, covering conflict avoidance, the effective DGX concurrency limit of about 2 parallel runs, and cloud versus DGX provider allocation.
4. **Initial vertical slice**: pick which module combines the TestKit foundation with the first batch of tests, grounded in the TestKit frequency data showing `expectMsg` and `TestProbe` as top priority.
5. **State rollup**: define how node states (`unported`, `red`, `green`, `do_not_port`) roll up to module pass rates and overall progress, so `manager` goal completion conditions are expressible on the graph.

## Out of scope

- Inferring codebase structure (module dependencies, test inventory, and related facts come directly from the included ledger)
- Final `do_not_port` decisions (propose candidates and rationales only)
