# Goal G0a: Ledger pipeline smoke test (first vertical slice)

English | [日本語](g0a-pipeline-smoke.ja.md)

Status: Defined, not yet issued (2026-11-11). Grounded in section 5.2 of the approved graph model proposal.
The purpose is not to advance the product, but to **verify one full cycle of ledger state transitions, completion checks, and rollups on real artifacts**.

## Target Nodes (2)

| id | Case count (approx.) |
|---|---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorPathSpec.scala` | 15 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/RelativeActorPathSpec.scala` | 4 |

Selection rationale: Neither spec uses `TestKit` or `ActorSystem` (no test infrastructure layer).
They depend only on `ActorPath` value semantics and do not touch the interim execution runtime policy.

## Prerequisites (in place at issuance)

- Crate layout is decided as Plan C plus port & adapter phase 1.
- The ledger converter is updated to be stateful, and rollups and completion checks can be computed with `ledger/tools/rollup.py`.

## Scope of work

1. Create the workspace skeleton: `crates/fraktor-actor` (including `kernel` and `adaptor` module separation in the port & adapter phase 1 layout). Do not create other crates.
2. Port the 2 tests. Following Plan C rules, place them under `crates/fraktor-actor/tests/` with one file per node. Count the actual test cases while porting and record them in the ledger's `cases` field.
3. Confirm the tests fail (red). Set the ledger status to `red`.
4. Make the tests pass with a minimal `ActorPath` implementation (green). Update the ledger `status` and `rust` fields (`crate` and `test_file`).
5. Confirm that `rollup.py --goal G0a` exits with code 0.

## write_scope

- `crates/fraktor-actor/**`
- `ledger/nodes.yaml` (only the entries for the 2 target nodes; edits to other nodes are caught in the diff and fail completion criteria)
- Initial workspace root configuration files such as `Cargo.toml` and `rust-toolchain.toml`

## provider

Handled as a foundation goal on cloud models (per approved issue 19 allocation). Effective concurrency of 1 is sufficient.

## Completion criteria (machine-checkable)

- `cargo test -p fraktor-actor` passes.
- `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a` exits with code 0.
- The ledger diff is limited to the 2 target nodes.
- `cases.total` for both nodes is recorded as an actual count (not left as an approximation).

## Non-goals

- Implementing `ActorSystem`, `TestKit`, or the executor (handled in G0b).
- Creating other crates or changing the ledger schema.
- Bringing in code from the old `fraktor-rs` repository.

## Ledger pre-processing at issuance

Immediately before issuance, update `goal: null` to `goal: G0a` for the 2 target nodes (`ActorPathSpec` and `RelativeActorPathSpec`). The ledger diff must contain only those 2 lines.

Tagging was performed as a fixed-procedure task after decision gate approval and has been pushed to `main`.

Verification requires the following command to report 2 nodes with status breakdown `{'unported': 2}` and exit with code 1 (all unported is expected before issuance):

```sh
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a
```

Only a human may remove or reassign tags (such as on cancellation).

## Issuance command

Run from a macOS clone after pulling the latest changes. The flag shape matches the prior `fraktor-rs` practice (`--pipeline --skip-git -w <workflow> -t <task>`).

```sh
cd <repo-root>
git pull

takt --runtime-assignment standard --pipeline --skip-git -w pekko-porting-ng -t "Execute G0a according to the goal definition in docs/goals/g0a-pipeline-smoke.md. Completion criteria are the 4 machine-checkable items in that document. Modifying ledger entries outside the target nodes or creating crates outside scope is prohibited."
```

Select the provider allocation via the assignment in `legacy-workflow/runtime.yaml`. While Codex is at its usage limit, use `--runtime-assignment interim-claude` (an interim assignment following the 2026-11-12 allocation rule).

The `pekko-porting-ng` workflow is implemented under `legacy-workflow/workflows/` (design in `docs/decisions/takt-workflow-design.md`).
`legacy-workflow/config.yaml` holds the minimal configuration (`concurrency: 1`, `base_branch: main`, and related defaults), while `legacy-workflow/runtime.yaml` holds provider assignments.

As a prerequisite, the run must be able to read Pekko v1.7.1 source files. Check out tag `v1.7.1` at `pekko/` directly under the worktree root (untracked by git and listed in `.gitignore`). For backward compatibility, `../pekko` is also checked (if triage cannot access the upstream source, it aborts and reports).

Commands for human verification after the run:

```sh
cargo test -p fraktor-actor
uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a
git diff --stat ledger/nodes.yaml
```
