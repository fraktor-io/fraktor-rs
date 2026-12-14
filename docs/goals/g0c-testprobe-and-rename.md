# Goal G0c: TestProbe, first consumer, and product surface rename

English | [日本語](g0c-testprobe-and-rename.ja.md)

Status: Defined, not yet issued (2026-11-13). Start awaits owner approval.
Grounded in chapter 4 and issue 12 of the approved graph model proposal (`docs/decisions/fable-graph-model-proposal.md`).
The rename was instructed by the project owner on 2026-11-13, along with approval of Decisions A through D (see "Approved decisions" below).

`kind: foundation` (foundation goal; run only 1 at a time)
`requires: [G0b]` (PR #21 merged into `main`, and `rollup.py --goal G0b` exits with code 0)

## Two stages of work

1. **Porting**: Port the 2 target nodes from Pekko v1.7.1 to green (workflow `pekko-porting-ng`).
2. **Renaming**: In the final task after porting finishes, rename upstream-origin names on the product surface and harness to `fraktor` (workflow `default`).

## Target Nodes (explicit list, 2)

| Order | id | kind | Case count (approx.) | needs.testkit |
|---|---|---|---|---|
| 1 | `testkit/src/test/scala/org/apache/pekko/testkit/TestProbeSpec.scala` | test | 16 | extends-pekko-spec, pekko-spec, test-actor, default-timeout, expect-msg, expect-no-message, test-probe, await-assert, fish-for-message, ignore-msg, calling-thread-dispatcher, set-auto-pilot (prerequisite flag: eventually) |
| 2 | `actor-tests/src/test/scala/org/apache/pekko/actor/ForwardActorSpec.scala` | test | 2 | extends-pekko-spec, pekko-spec, test-actor, expect-msg |

Only a human may add or remove nodes.

## Dependency closure

- On a temporary copy of the ledger including G0b's output (`8645638`), tagging these 2 nodes with `goal: G0c` causes `check_needs.py --goal G0c` to exit with code 0 (needs closure OK; verified on 2026-11-13). Capabilities provided by G0b assume G0b is completed on `main`.
- Components to build (proposal chapter 4):
  - `TestProbe`, `expectNoMessage`, `ignoreMsg`, `fishForMessage`, `awaitAssert`, and `AutoPilot` (`setAutoPilot`)
  - `ask` and `pipeTo`
  - Child actor creation (`childActorOf`), restarts via supervision strategy, `watch`, and `Terminated`
- The first case in `TestProbeSpec` requires `expectMsg(0.millis, "hello")` to pass immediately after `ask` (the upstream comment cites `CallingThreadDispatcher` as the reason). In G0b, `expectMsg` drives the executor from the test thread while waiting. Decide during the run's design phase whether this approach suffices or another mechanism is needed, and report the rationale.
- Continue following the interim execution runtime policy from issue 14 (custom executor, local queues within a shard, channels only at boundaries, replaceable boundary).
- Preserve Pekko's message-ordering guarantee (messages from the same sender to the same recipient arrive in send order). In G0b PR #21, CodeRabbit noted that mixing `ActorContext::tell` and `ActorRef::tell` could reorder messages. If not fixed when PR #21 merges, fix it in G0c.

## Approved decisions (2026-11-13)

- **A. Timing of the rename**: Perform the rename as the final task after G0c porting finishes. Because the manager validates workflow names against `legacy-workflow/config.yaml` in `main`'s worktree when queueing tasks, renaming workflows mid-goal would prevent queueing tasks under the new name until the change reaches `main`.
- **B. Ledger exception**: Add only the `rust.test_file` field of the `PekkoSpec` node (a G0b node) as an exception in G0c's `write_scope`, because the rename changes its file path.
- **C. Scope of the rename**: Include the instruction and knowledge filenames under `legacy-workflow/facets/`. Doc comments that record upstream correspondence (such as `Mirrors org.apache.pekko...`) state facts and are excluded.
- **D. Next goal**: The next goal is G0c, and the rename is included in G0c.

## Rename scope (final task)

### Included

- **Fixture types and derived names** (`crates/fraktor-testkit`):
  - Types `PekkoSpec` to `FraktorSpec`, `PekkoSpecHooks` to `FraktorSpecHooks`
  - Module `pekkospec` to `fraktorspec`
  - Files `pekko_spec.rs`, `pekko_spec_hooks.rs`, and `pekko_spec_test.rs` to `fraktor_spec*.rs`
  - `src` and test files referencing them (`implicit_sender_value.rs`, `lib.rs`, and files under `tests/`), including files added during G0c porting
- **Configuration key prefix**: `pekko.` to `fraktor.` (for example, `pekko.test.default-timeout` in `TestKitSettings` documentation). No configuration system exists yet, so keys appear only in documentation.
- **Workflow names**: `pekko-porting-ng` to `fraktor-porting-ng`, and `pekko-port-node` to `fraktor-port-node`. Update filenames, `name`, `call` references, `manager.workflows` in `legacy-workflow/config.yaml`, and step keys in `legacy-workflow/runtime.yaml` (such as `pekko-port-node/classify-red`).
- **Rules file**: `legacy-workflow/workflows/rules/pekko-coding-rules.md` to `fraktor-coding-rules.md`. Add the naming rule: "Do not use upstream names on the product surface (types, modules, files, public APIs, configuration keys, workflows, and facet names)." Exceptions are upstream test data strings, ledger node IDs, and doc comments recording upstream correspondence.
- **Facets**: `legacy-workflow/facets/instructions/pekko-*.md` (8 files) to `fraktor-*.md`, and `legacy-workflow/facets/knowledge/pekko-porting-rules.md` to `fraktor-porting-rules.md`. Update references from workflows and `output-contracts`.
- **Design doc references**: Name references in `docs/decisions/takt-workflow-design.md`.

### Excluded

- Upstream test data strings (`"pekko://..."`, `"PekkoCustomSpec"`, and similar literals)
- Ledger node IDs and capability IDs / regular expressions in `ledger/capabilities.yaml` (used to match upstream Scala files)
- Doc comments recording upstream correspondence (`Mirrors org.apache.pekko...`) and prose referring to upstream Pekko
- Past goal documents (`docs/goals/g0a-pipeline-smoke.md` and `docs/goals/g0b-testkit-seed.md`), kept as execution records
- `pekko/` directly under the worktree root (the upstream source checkout location)

## Placement

- Place `TestProbe` and other TestKit capabilities in `crates/fraktor-testkit/src`.
- Place `TestProbeSpec` tests in `crates/fraktor-testkit/tests/` (1 file per node).
- Place `ForwardActorSpec` tests in `crates/fraktor-actor/tests/` (Plan C rule 3: `actor-tests` belong in the actor crate being verified, with `fraktor-testkit` as a `dev-dependency`).
- Place implementations of `ask`, `pipeTo`, child actors, supervision, and `watch` in `crates/fraktor-actor`.

## write_scope

- Porting stage:
  - `crates/fraktor-testkit/**`
  - `crates/fraktor-actor/**`
  - Workspace root `Cargo.toml` and `Cargo.lock`
  - `ledger/nodes.yaml`: only the 2 target nodes and the `rust.test_file` field of the `PekkoSpec` node (Decision B exception)
- Renaming stage (in addition to the above):
  - `legacy-workflow/workflows/**`, `legacy-workflow/facets/**`, `legacy-workflow/config.yaml`, `legacy-workflow/runtime.yaml`
  - `docs/decisions/takt-workflow-design.md`

If changes outside scope are required, stop and report.

## Completion criteria (machine-checkable)

- AC1: `cargo test -p fraktor-testkit` passes.
- AC2: `cargo test -p fraktor-actor` passes (`ForwardActorSpec` passes, with no regressions in G0a or G0b).
- AC3: `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0c` exits with code 0.
- AC4: Running the same rollup for `--goal G0a` and `--goal G0b` exits with code 0 for both (no regressions).
- AC5: `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0c` exits with code 0.
- AC6: The ledger diff after the issuance pre-processing commit is limited to the 2 target nodes and the `rust.test_file` field of the `PekkoSpec` node.
- AC7: `cases.total` is recorded as actual counts for both nodes, along with `rust.crate` and `rust.test_file`. `PekkoSpec`'s `rust.test_file` points to the renamed path.
- AC8: The rename is complete, verified by all 5 checks below returning no matches:
  - `git ls-files crates legacy-workflow | grep -i pekko`
  - `git grep -n -E '\b(struct|trait|enum|mod|type|fn)\s+\w*[Pp]ekko' -- crates`
  - `git grep -n -E '\buse\b.*[Pp]ekko' -- crates`
  - `git grep -n 'pekko\.test\.' -- crates`
  - `git grep -n -E 'pekko-(porting|port-node|coding-rules|classify-red|ledger-update|loop-judge|port-test|review-equivalence|triage|verify-green-loop-judge|verify-red-loop-judge)' -- legacy-workflow docs/decisions`
- AC9: `manager.workflows` in `legacy-workflow/config.yaml` lists `fraktor-porting-ng`, both `fraktor-porting-ng` and its callee `fraktor-port-node` resolve, and the naming rule is added to `fraktor-coding-rules.md`.
- AC10: In-workflow mechanical checks, equivalence review, and `legacy-workflow/workflows/rules/` checks pass. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all --check` pass.
- AC11: Submit the output as a draft PR with the 6-item completion report and stop there. Do not start the next goal.

## Non-goals

- Layer 2 and higher infrastructure (`EventFilter`, `TestLatch`, `within`, `awaitCond`, and similar APIs), except what `TestProbeSpec` requires
- General-purpose implementations of `TestActorRef`, `TestFSMRef`, or `CallingThreadDispatcher` (leave the minimal mechanism needed for `TestProbeSpec` to the run's design judgment)
- `typed`, HOCON or other configuration systems, and logging
- Changing the ledger schema, marking nodes `do_not_port`, excluding cases, or changing `kind`
- Modifying `ledger/tools/`, or modifying `legacy-workflow/` before the renaming stage
- Bringing in code from the old `fraktor-rs` repository

## provider

Cloud models, as this is a foundation goal (issue 19). Effective concurrency is 1. While Codex is at its usage limit (expected recovery 2026-11-17), use the `interim-claude` assignment in `legacy-workflow/runtime.yaml`.

## Ledger pre-processing at issuance (performed by a human)

Run after PR #21 is merged into `main`.

1. Change `goal: null` to `goal: G0c` for the 2 target nodes (2-line ledger diff only).
2. Run the following checks to confirm:
   - `rollup.py --goal G0c` reports 2 nodes with status breakdown `{'unported': 2}` and exits with code 1.
   - `check_needs.py --goal G0c` exits with code 0.

## Assumptions and remaining risks

- There is not yet a permanent solution for placing Pekko source files in the run worktree (under `takt-worktrees`). Until a permanent fix lands, the manager prepares v1.7.1 at `pekko/` directly under the task worktree (same workaround as G0b). If triage stops because it cannot read the upstream source, resume with the same workaround.
- `TestProbeSpec` has 16 cases and is heavier than all 4 nodes of G0b combined. It is unverified whether `max_steps: 80` is sufficient.
- The renaming stage edits the workflow files themselves, so run that stage with `default` instead of `pekko-porting-ng`.

## Commands for human verification after the run

```sh
cargo test -p fraktor-testkit
cargo test -p fraktor-actor
for g in G0a G0b G0c; do uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal $g; done
uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0c
git ls-files crates legacy-workflow | grep -i pekko
git diff --stat ledger/nodes.yaml
```
