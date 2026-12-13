# Implementation Strategy Graph Model Proposal

English | [日本語](fable-graph-model-proposal.ja.md)

Status: **approved** (2026-11-11, human-approved; item 20 decided 2026-11-13; `not_built` classification added 2026-11-25).

Authored and approved on 2026-11-11 (see [Responses to Approval Items](#responses-to-approval-items) at the end). Grounded in the frozen baseline `docs/baseline/pekko-v1.7.1/` and recount measurements from `ledger/tools/recount_supplement.py`. The body remains as proposed, with inline notes where subsequent decisions closed open branches.

Inputs: the 6 files in `fable-input-fraktor-restart-v1.1.zip`. Verified with `cmp` that the bundled `ledger.yaml` and `module-deps.dot` match `docs/baseline/pekko-v1.7.1/` byte-for-byte. Decisions 1–3 from `05-decisions-and-spikes.md` are taken as premises.

## Evidence Markers

Every figure carries its source marker:

- **[Ledger]**: recalculated from bundled `ledger.yaml` and `module-deps.dot`.
- **[Recount]**: supplemental regex recount across all 1,262 ledger files in a Pekko v1.7.1 checkout (not in the frozen baseline; presence-based approximation that misses usage via inheritance or helpers).
- **[Inspected]**: directly verified by reading declarations, case names, and lines in Pekko v1.7.1 files.
- **[Estimated]**: inferred from the three above; unverified.

Reproduce **[Ledger]** and **[Recount]** via:

```sh
python3 ledger/tools/recount_supplement.py --baseline <ledger.yaml or JSON> --pekko <Pekko v1.7.1 checkout>
```

## Summary

1. **Node granularity**: 1 node = 1 Pekko test-class file, keyed by repo-relative file path (not `<module>:<class>`, which has 31 collisions **[Ledger]**).
2. **Edges**: 3 types (`impl`, `infra`, `semantic`). The scheduler enforces only goal-level `requires` and `write_scope`; node-level edges serve as rationale.
3. **Goals**: explicit node sets completed when all nodes are `green` or `do_not_port` with zero regressions (extended 2026-11-25 to include complete `not_built` nodes).
4. **First vertical slice**: 3 sequential goals (`G0a`, `G0b`, `G0c`), 8 nodes, ~41 cases. Requires an execution-runtime decision or provisional policy before `G0b`.
5. **Primary metric**: class-count pass rate `G / (N - X)` (later `G / (N - X - B)`). Baseline case counts omit 314 `taggedAs` cases **[Recount]** and cannot serve as the denominator.

## 1. Node Granularity

### Proposal

Keep 1 Pekko test-class file = 1 node, with three additions:

- **File-path IDs**: unique key is the Pekko repo-relative file path; `<module>:<class>` stays as a display name.
- **Node `kind`**: `test` (default) or `fixture` (case-less base classes/helpers such as `PekkoSpec`, excluded from the pass-rate denominator; changing to `fixture` requires human approval).
- **Per-case accounting on the node**: do not split nodes; track `total`, `ported`, `passing`, and human-approved per-case exclusions (`excluded`) as node attributes.

Modules are aggregation keys and goals are node subsets, not nodes. The node set is the 1,262 baseline files, excluding 179 `src/multi-jvm` files (8 modules) and tests whose filenames do not end in `Spec`, `Suite`, `Test`, or `Tests` **[Ledger]**.

### Rationale

- `<module>:<class>` collides on 31 IDs across 64 files (29 same-language different packages, 2 Java/Scala same name; e.g., `remote:RemoteDeathWatchSpec`, `actor-typed-tests:ActorSystemSpec`), whereas file paths are 100% unique **[Ledger]**.
- Most nodes fit in one run: median 3 cases, P90 14, max 121; 837 nodes (66%) have <= 5 cases and 63 have >= 21 **[Ledger]**.
- All 1,262 files exist in v1.7.1 and match baseline counts **[Recount]**.
- 184 nodes have 0 baseline cases **[Ledger]**: 14 are real tests with only `taggedAs` cases (198 cases), 13 are abstract classes/traits, and 157 include compile-only, API, benchmark, and TCK files **[Recount]/[Estimated]**—so zero count cannot auto-classify `fixture`.
- Per-case exclusions are essential: e.g., `ActorRefSpec` has 12 cases where 3 explicitly test Java serialization **[Inspected]** (10 files, 63 sites across the repo **[Recount]**).

### Rejected Alternatives

| Alternative | Why Rejected |
|---|---|
| Module as node | Only 32 test modules; `stream-tests` has 254 classes **[Ledger]**—too coarse for progress tracking. |
| Test case as node | Baseline cannot name cases and misses 314 `taggedAs` cases **[Recount]**; 7,500+ nodes is unmanageable. |
| Package group as node | 151 `(module, package)` partitions (excluding `docs`), median 2, max 179, 50 single-class partitions **[Ledger]**; unstable grouping. |
| Implementation symbol/feature | Only 292/1,262 tests map to impls **[Ledger]**; would invent a spec taxonomy. |

## 2. Edge Types

### Proposal

| Edge | Direction | Source & Confidence | Ordering Effect | Concurrency Effect |
|---|---|---|---|---|
| `impl` | Test node -> impl module | Transitive closure of module `dependsOn` (unseparated scopes) **[Ledger]** | Upstream modules outside `write_scope` precede via `requires` | Goals with overlapping `write_scope` do not run concurrently |
| `infra` | Test node -> test infra | Not in baseline; presence-extractable **[Recount]** | Gates `unported -> red` | Only 1 `foundation` goal runs at a time |
| `semantic` | Test node -> test node | Not in ledger; added with rationale by triage/human | Priority within a goal only (not a gate) | None |

`infra` targets three categories: capabilities (`TestProbe`, `expectMsg*`, `EventFilter`, `TestLatch`), base fixtures (`PekkoSpec` x340, `StreamSpec` x186, `ActorTestKit` x186 **[Recount]**), and cross-module test sources (12 edges targeting 0-main-line test modules such as `remote -> actor-tests` **[Ledger]**). Gate `infra` coarsely at 3 tiers (§4).

Scheduler rules (enforcing only `requires` and `write_scope`):
- Start a goal once all `requires` goals are `done`.
- Run two goals concurrently only when `write_scope` is disjoint and at most one is a `foundation` goal.
- Cap concurrency at 2 goals.

### Rationale

- 152 module dependency edges form an acyclic 15-layer DAG (12 to test-only modules, 38 to 6 testkit modules) **[Ledger]**.
- Import approximation covers only 223 classes (17.7%), 222 of which fall inside module closure (the sole exception, `LoggingAdapterTest -> stream`, is a misresolution of `event.ActorWithMDC.Log` **[Inspected]**).
- 32 modules (1,244 test classes, 98.6%) transitively depend on `testkit` **[Ledger]**; gating `red` on `infra` prevents baking guessed TestKit APIs into ported tests.

### Rejected Alternatives

| Alternative | Why Rejected |
|---|---|
| Order classes via import approximation | Covers 17.7%, 99.6% redundant with module deps **[Ledger]**. |
| Collapse edges into one `depends_on` | Cannot distinguish `impl` (does not block `red`) from `infra` (blocks `red`). |
| Gate only `green` on `infra` | Accumulates tests written against nonexistent TestKit APIs. |
| Auto-extract `semantic` | No factual source exists. |
| Use module layer number directly as priority | Distorted by unseparated test-scope edges. |

## 3. Goal Slicing

### Proposal

A goal is an explicit node list with `requires`, `write_scope`, and ledger-only completion criteria:

```yaml
goal:
  id: G0b
  title: TestKit Seed and Minimal Actor Kernel
  kind: foundation        # foundation | port
  nodes:                  # Explicitly enumerated; modified by humans only
    - testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala          # fixture
    - testkit/src/test/scala/org/apache/pekko/testkit/ImplicitSenderSpec.scala
    - testkit/src/test/scala/org/apache/pekko/testkit/DefaultTimeoutSpec.scala
    - testkit/src/test/scala/org/apache/pekko/testkit/TestActorsSpec.scala
  requires: [G0a]         # Wait until all required goals are done
  write_scope:            # Must be disjoint from other running goals
    - {pekko_module: testkit, package: testkit}
    - {pekko_module: actor, package: actor}
  provider: cloud
```

Completion states (computed strictly from the ledger):
- `ported`: all nodes are `red`, `green`, or `do_not_port`.
- `done`: all nodes are `green` or `do_not_port` (extended 2026-11-25 to include complete `not_built` checked by `ledger/tools/rollup.py` `not_built_problems`) with zero regressions (no node that started `green` turned non-`green`). `fixture` nodes count as `green` once ported.

Goal kinds: `foundation` (test infra and shared core; max 1 concurrent) and `port` (one `(module, package)` partition; initial size 5–15 nodes, or 1 node if >= 21 cases). Run `G0a` solo first, then 2 concurrent streams (1 foundation/core + 1 TestKit/ActorSystem-free `actor-tests` stream: 47 classes, ~405 cases, 26 in `util` **[Recount]**).

Authority split:

| Action | Authorized Actor |
|---|---|
| `unported -> red`, `red -> green` | Run |
| `green -> red` (regression) | Automated |
| `-> do_not_port` / `-> not_built` and reverts | Human only |
| Per-case exclusions, changing `kind` to `fixture` | Human only (run proposes) |
| Modifying goal `nodes`, `requires`, `write_scope` | Human only |

Manager instructions include three prohibitions: never mark a node `do_not_port`, never write outside `write_scope`, and never change the status of nodes outside the goal. If a `port` goal requires changes to test infrastructure, stop and report so a human can issue a `foundation` goal.

*Addendum (2026-11-12)*: The original "~2 effective DGX concurrency" assumption was superseded by the measured fleet-wide budget of 16 (`docs/decisions/spark-operation-rules.md` §3). The 2-goal concurrency limit (Item 10) remains in place for write-conflict control on `actor`.

## 4. First Vertical Slice

### Proposal

Three sequential goals (8 nodes: 7 tests + 1 fixture; 41 baseline cases):

| Goal | Nodes (Baseline Cases) | Deliverables |
|---|---|---|
| `G0a` Ledger pipeline smoke | `actor-tests`: `ActorPathSpec` (15), `RelativeActorPathSpec` (4) | ActorPath parsing/formatting; ledger transitions, completion, rollup |
| `G0b` TestKit seed & minimal actor kernel | `testkit`: `PekkoSpec` (fixture), `ImplicitSenderSpec` (1), `DefaultTimeoutSpec` (1), `TestActorsSpec` (2) | `ActorSystem` start/stop, `Props`, `actorOf`, send/sender, `testActor`, `expectMsg` |
| `G0c` TestProbe & first consumer | `testkit`: `TestProbeSpec` (16); `actor-tests`: `ForwardActorSpec` (2) | `TestProbe`, `expectNoMessage`, `ask`, child spawn/restart, `AutoPilot`, `watch` |

`G0a` uses neither `ActorSystem` nor `TestKit` **[Inspected]**, isolating pipeline verification from runtime decisions. `G0b` and `G0c` co-develop TestKit and minimal actor kernel because `testkit` depends on `actor` while `actor` has 0 test classes of its own **[Ledger]**.

#### Test Infrastructure Tiers (`actor-tests`, 177 classes **[Recount]**)

| Tier | Capabilities | `actor-tests` Classes (Cases) | Verifying `testkit` Nodes |
|---|---|---|---|
| None | Neither `ActorSystem` nor `TestKit` | 47 (405) | None |
| 1 | `PekkoSpec`, `testActor`, `ImplicitSender`, `expectMsg*`, `expectNoMessage`, `TestProbe`, `expectTerminated` | 64 (377) | `G0b` and `G0c` |
| 2 | Tier 1 + `EventFilter`, `TestLatch`, `within`, `awaitAssert`, `awaitCond`, `fishForMessage` | 58 (484) | `TestEventListenerSpec` (9), `PekkoSpecSpec` (4), `TestTimeSpec` (2) |
| 3 | Tier 2 + `TestActorRef`, `TestFSMRef`, `CallingThreadDispatcher`, `TestBarrier`, `AutoPilot` | 8 (97) | `TestActorRefSpec` (23), `TestFSMRefSpec` (6) |

*Branch closed (2026-11-11)*: Classic (`untyped`) is built first and `typed` on top, matching Pekko's own dependency (`actor-typed -> actor`). The alternate `G0b-T` / `G0c-T` branch was rejected and retained for history only.

## 5. Rollups

All metrics are computed from the ledger (never stored redundantly):

| Symbol | Definition |
|---|---|
| `N` | Count of `kind: test` nodes in set `S` |
| `G, R, U, X, B` | Counts of `green`, `red`, `unported`, `do_not_port`, `not_built` in `N` |
| Target `D` | `N - X - B` (`N - X` before the 2026-11-25 `not_built` addendum) |
| Pass rate | `G / D` (shown alongside exclusion rate `X / N` and not-built rate `B / N`) |
| Started rate | `(R + G) / D` |

- **Overall progress** sums across all nodes (never unweighted average of module pass rates).
- **`fixture` nodes** are excluded from `N` and reported separately (`m of k fixtures ported`).
- **Passing case count** is reported as an absolute secondary metric (reference denominator `>= 7,561`), not a completion criterion.
- Expected check values after the first vertical slice (0 `do_not_port`, 1 `fixture` `PekkoSpec`): `testkit` 4/14 (28.6%), `actor-tests` 3/177 (1.7%), overall 7/1,261 (0.56%).

## 6. Risks and Open Dependencies

Key dependencies: runtime execution model (provisional custom sharded executor adopted via Item 14), crate structure (Plan C adopted), `no_std`, and config scope (`PekkoSpec` uses `ConfigFactory` **[Inspected]**).

Key risks: (1) 314 missing `taggedAs` cases in frozen baseline (addressed via supplement, Item 18); (2) missing TestKit capabilities in baseline table (`EventFilter` 471, `testActor` 805, `expectTerminated` 348, `TestSubscriber` 1,996 **[Recount]**); (3) presence-only tier classification; (4) unseparated `dependsOn` scopes; (5) 179 `multi-jvm` files outside the node set; (6) compile-error isolation across nodes (mitigated by Plan C 1-file-per-integration-test); (7) `already_green` nodes; (8) time-dependent tests (`Thread.sleep` x295, `eventually` x108, `TimingTest` x279, `LongRunningTest` x192); (9) human bottleneck on per-case exclusions; (10) `TestActorRef.underlyingActor` under single ownership; (11) unmeasured initial goal sizes; (12) undefined `semantic` workflow.

## Responses to Approval Items

On 2026-11-11, Items 1–19 were approved (Item 20 decided Yes on 2026-11-13: all 173 `docs` nodes set to `do_not_port`):

| Item | Summary | Decision | Specific Directives |
|---|---|---|---|
| 1 | 1 node = 1 test-class file | Yes | |
| 2 | File path as unique key, `<module>:<class>` display name | Yes | Keep both `id` and `name` |
| 3 | `test` / `fixture` kinds; exclude `fixture` from denominator | Yes | |
| 4 | Human-only per-case exclusions on node | Yes | |
| 5 | Three edge types (`impl`, `infra`, `semantic`) | Yes | |
| 6 | Scheduler enforces only `requires` and `write_scope` | Yes | |
| 7 | `infra` gates `unported -> red` | Yes | |
| 8 | Import approximation is hint only | Yes | |
| 9 | Explicit node-set goals; `done` = all `green`/`do_not_port` + no regressions | Yes | Extended 2026-11-25 to include complete `not_built` |
| 10 | Max 1 `foundation`, max 2 total concurrent goals | Yes | |
| 11 | Initial goal size 5–15 nodes, revise via measurement | Yes | |
| 12 | First slice = `G0a`, `G0b`, `G0c` (8 nodes) | Yes | |
| 13 | Start with TestKit-free `G0a` | Yes | |
| 14 | Runtime decision or provisional policy before `G0b` | Yes | Provisional policy: custom executor, local per-shard queues, swappable boundary channels; finalize after first-slice measurements |
| 15 | Start 2nd concurrent stream after `G0a` | Yes | |
| 16 | Primary metric `G / (N - X)` alongside exclusion rate | Yes | Extended 2026-11-25 to `G / (N - X - B)` with `B / N` |
| 17 | Overall progress sums all nodes | Yes | |
| 18 | Fix `taggedAs` recount and TestKit capability inventory | Yes | Never mutate frozen baseline; place recount in `docs/baseline/pekko-v1.7.1/supplement-recount.md` |
| 19 | Cloud for `foundation`, DGX for `port` | Yes | As proposed |
| 20 | Mark 173 `docs` classes `do_not_port` | Yes | Owner decision 2026-11-13; applied to ledger |

### Additional Decisions

- **Classic before typed (2026-11-11)**: Build classic (`untyped`) first and `typed` on top, fixing the first vertical slice to `G0a`, `G0b`, `G0c`.
- **`not_built` classification (2026-11-25)**: Added node status `not_built` and per-case `cases.not_built` for cases where upstream tests verify a source-language helper itself and Rust language features, the standard library, or existing public APIs preserve the observable behavior—recorded case by case with `reason`, Rust `alternative`, and human approval (full definition and eligibility criteria in `ledger-schema-draft.md`), updating Items 9 and 16. First applied to `PFBuilderTest` and `MatchBuilderTest` (`docs/goals/issue-145-partial-function-builders.md`).
