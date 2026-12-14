# TAKT Workflow Design (Porting Pipeline)

English | [日本語](takt-workflow-design.ja.md)

> **[Historical / Retired]**: Legacy TAKT workflow definitions and configuration were retired in commit `35d4f952acb7`, and reusable rules were consolidated into [docs/guides/coding-rules.md](../guides/coding-rules.md) and [docs/guides/porting-rules.md](../guides/porting-rules.md). References to `legacy-workflow/` below document historical pre-retirement design; pre-retirement files can be inspected at commit `20d5607d3744`.

Status: **Historical (retired)**. Originally designed on 2026-11-11 and validated up to `takt 0.77.0`. Standard personas and policies were used as-is, and rejection limits (Decision c) were encoded as TAKT `loop_monitors` (`cycle` + `threshold` + `judge`) that `ABORT` to a human when judged unproductive.

### `takt 0.77.0` Updates (2026-12-04, #1009)

Updated to match TAKT changes since 2026-11-25 (inventory in `docs/design/issue-1009-takt-reuse.md`):

- **Isolated config verification**: Run `TAKT_CONFIG_DIR="$T" takt --no-update-notifier workflow doctor <workflow>` with a clean `T=$(mktemp -d)` containing only `language: ja` in `config.yaml` so global `provider:` settings do not collide with project `runtime.yaml` (`Mixed provider configuration`).
- **Merge-stage split**: `takt_merge_goal_pr` uses `until: merge` (`merge.workflow`) for approved/auto-merge goals and `until: prepare` (builtin `merge-prepare`) for approval-gated goals.
- **Merge-queue gate (`merge-review-fix-simple-thread-gate`)**: Because `main` uses a Merge Queue, after the unresolved-thread gate the workflow enqueues via `gh pr merge --auto --squash --match-head-commit <HEAD>` and only returns `COMPLETE` once the PR is `MERGED` and all closed issues (at least 1) are `CLOSED`; dequeue, close, or timeout triggers `ABORT` (`tools/merge-gate/merge_queue_gate.py`).
- **Goal PR body**: Generated from `takt_complete_goal` summary containing `Closes #<issue>`. Issue-targeted pipelines (`takt -i <N> --pipeline --auto-pr`) already inject `Closes #<N>`, so `pipeline.pr_body_template` is not overridden.

### `takt 0.75.0` Validation (2026-11-12)

Re-validated the `0.74.0` architecture on `takt 0.75.0` with no workflow or facet changes needed (`takt workflow doctor` OK for `fraktor-porting-ng` and `fraktor-port-node`; `takt workflow inspect` identical; full project facets rendered in `takt prompt` within the 2,000-char inline budget).

Key `0.74.0` architectural choices retained in `0.75.0`:

- **Subworkflow split**: Root `fraktor-porting-ng` loops over goal nodes via `workflow_call` into callable `fraktor-port-node`, which returns `node_green`, `goal_complete`, or `needs_human`.
- **System-step verification**: `verify_red` and `verify_green` run deterministic Python scripts (`ledger/tools/verify_red.py`, `verify_green.py`) returning structured JSON for `when(...)` transitions, falling back to a lightweight `classify-red` agent only on unclassifiable output (Decision d).
- **Out-of-run human decisions**: Unapproved exclusions return `needs_human`; humans record approvals in `cases.excluded` in the ledger and re-run.
- **Provider routing in `runtime.yaml`**: `workflow_system_commands.custom_scripts: true` lives in `legacy-workflow/config.yaml`; provider/model assignments live in `runtime.yaml`, not workflow YAML.
- **Standard persona update**: Equivalence review uses `testing-reviewer` (renamed from `qa-reviewer`).

Assumptions removed in `0.75.0`:
- `permission judge` (`manager-permission-judge`, `manager.sensitive_paths`) and `director.patrol_interval` were retired; manager patrol covers daemon-level monitoring.
- Manager patrol (daemon-level, 1,800 s interval, scope check) is distinct from workflow `loop_monitors` (in-run consecutive rejection counters: 3 for review, 5 for verify).

### Preserving Run Artifacts on `needs_human` / `ABORT` (2026-11-12)

Policy: non-interactive runs ending in `needs_human` or `ABORT` must never discard worktree changes or `.fraktor-state/runs/<run>/` reports. Resume via `takt resume` (CLI) or `requeue`/`retry` (manager tasks), and record `goal` on target nodes at dispatch time rather than on `green` so `rollup.py --goal` never declares premature completion.

### Premises, Dependencies, Bootstrap, and Builtin Audit (`v5`, 2026-11-12)

First `G0a` live runs surfaced five issues (`P1`–`P5`):

- **P1 (`triage` 5-way split)**: Split unready prerequisite infra vs. missing upstream source into distinct `ABORT` branches. Prerequisites inside the goal's `write_scope` proceed as `bootstrap` to `port-test`; prerequisites outside `write_scope` `ABORT` as ordering errors. Precedence: missing source -> ordering error -> unapproved exclusions (`needs_human`) -> `bootstrap` -> normal flow.
- **P2 (`rate_limit_fallback.switch_chain`)**: Enabled builtin 1-step cloud fallback (`claude`) in `legacy-workflow/config.yaml` without auto-demoting judgment steps to DGX.
- **P3 (In-worktree `pekko/` checkout)**: Because TAKT fixes `external_directory: deny` for `opencode`, `tools/pekko-source/prepare_pekko_source.sh` was wired into `fraktor-porting-ng`'s `workflow_config.runtime.prepare` (requiring `workflow_runtime_prepare.custom_scripts: true`) to idempotently prepare `pekko/` at the baseline commit from `tools/pekko-source/pekko-baseline.env`.
- **P4 (`needs` schema & capability mapping)**: Grounded `needs.testkit` / `needs.premise_flags` in `docs/baseline/pekko-v1.7.1/supplement-recount.md` §2 and planned `ledger/capabilities.yaml` for goal closure checks.
- **P5 (Builtin audit & `runtime.yaml` adoption)**: Adopted `runtime.yaml` `provider.targets` early: strong cloud models (`cloud-codex` / `cloud-claude`) for planning, triage, classification, reviews, loop-judges, and post-review fixes; weaker/DGX models (`dgx-flash`) for initial `port-test`, `implement`, and `ledger-update`, with a promotion ladder (`at: 2`) on `port-test`.
- **`verify_green` fix (2026-11-12)**: Standardized verify system steps on `uv run --with pyyaml`, stopped swallowing `ModuleNotFoundError` in `verify_green.py`, and added `rustfmt` to `port-test`.

### Builtin Reuse and Facet Ordering (`v3` / `v4`, 2026-11-11)

- Delegated the implement/review/fix loop to builtin `mini-core` via `workflow_call`, injecting `fraktor-porting-rules` first in `plan_knowledge` and `development_knowledge`.
- Because TAKT inlines only the first 2,000 characters of concatenated knowledge/policy, `fraktor-porting-rules` is kept under 2,000 characters and checked by `tools/takt-facets/knowledge_budget_test.py`.
- `fraktor-coding-rules` (`docs/guides/coding-rules.md`) was moved from `policy` (where builtin `contract-change` exceeded 2,000 chars) to `all_steps.rules` (workflow-wide rule, never truncated).
- Replaced custom step definitions with builtin fragments (`development-core-write-tests`, `development-testing-reviewer`, `test-report`, `findings-handling`, `plain-terminology`) and `{extends:...}` for project diffs (`fraktor-port-test`, `fraktor-review-equivalence`, loop-judge instructions, `equivalence-review`).
- Kept only ledger/upstream-specific facets custom (`fraktor-triage`, `fraktor-classify-red`, `fraktor-ledger-update`, `fraktor-porting-rules`, `fraktor-coding-rules`).

### Loop Monitor Mechanics

- **Review loop**: `cycle: [develop, equivalence-review]` with `ignore_steps: [verify_green]`, threshold 3 consecutive rejections -> judge (`develop` vs. `ABORT`).
- **Verify loops**: `verify_red` (`[port-test, verify_red]`, ignoring `save-port-test-response` and `classify-red`) and `verify_green` (`[develop, verify_green]`), threshold 5 consecutive rejections -> judge (`continue` vs. `ABORT`).
- **Goal completion gate**: `port_node -> goal_complete_gate -> port_node` x5 triggers a separate judge.
- **Global cap**: root `max_steps: 80` bounds total steps across parent, child, and `mini-core`.

## 1. Workflow Invariants

- 1 run = 1 goal, processed 1 node at a time, strictly within `write_scope`.
- Test-first: no implementation without confirmed `red`.
- Only humans authorize case exclusions, `do_not_port`, and `not_built`.
- Ledger transitions follow `unported -> red -> green` with measured case counts.
- Mechanical gates run before review.
- Implementation steps cannot edit test files.

## 2. Step Structure

### 2.1 `triage` (read-only, cloud)

Inspects upstream test/source, actual case count, `needs`, and `infra`; branches to `ABORT`, `needs_human`, or `port-test` (including `bootstrap`).

### 2.2 `port-test` (test files only)

Ports 1 node = 1 file under target crate `tests/` with upstream baseline header; branches to `needs_human` or `verify-red`.

### 2.3 `verify-red` (mechanical)

Runs `cargo test` to confirm expected failure (compile error or assertion failure) and marks `red` in the ledger; loops back to `port-test` on unexpected pass/failure.

### 2.4 `implement` (`write_scope` impl only, tests read-only)

Writes minimal implementation respecting ownership, Port & Adaptor Stage 1, and crate rules (via `mini-core`).

### 2.5 `verify-green` (mechanical)

Runs `cargo test`, `cargo clippy`, `cargo fmt --check`, `syn-check`, and `aislop`; loops back to `implement` on failure.

### 2.6 `equivalence-review` (read-only, distinct cloud model)

*(Retired 2026-11-25 by owner decision; replaced by independent design review.)* Checked porting fidelity and behavioral compatibility against upstream Pekko.

### 2.7 `ledger-update` (target ledger node only)

Marks `green`, records measured `cases` and `rust` fields, and checks goal completion via `ledger/tools/rollup.py --goal <ID>`.

## 3. Human-on-the-Loop (HOTL) Escalation

No synchronous human checkpoints exist inside a run. Unapproved exclusions (`needs_human`), unproductive loops (`ABORT`), and `write_scope` expansions end the run with reports preserved; humans update the ledger or goal and resume.

## 4. Provider Allocation Principles

- Judgment steps (`triage`, `equivalence-review`, `loop-judge`, post-review fixes): top cloud models.
- Volume steps (`port-test`, initial `implement`, `ledger-update`): originally kept on cloud during foundation goals until procedures stabilized, then superseded by the 2026-11-12 `runtime.yaml` allocation above (which routed `G0a` test and implementation steps to the weaker DGX model while keeping planning, triage, review, and post-review fixes on strong cloud models).
- Mechanical steps (`verify-red`, `verify-green`, `rollup`): no LLM.

## 5. Differences from Legacy `fraktor-rs` Workflow

- `syn-check` replaces `dylint`; `aislop` remains.
- Ledger + `rollup.py` replace manual gap-analysis docs as progress source of truth.
- `implement` cannot edit test files.
- Exclusion escalations are explicit step transitions.

## 6. Settled Design Decisions (All Accepted 2026-11-11)

- **a.** Single workflow for all goals (provider switches via runtime config).
- **b.** Single unified `equivalence-review` step during foundation phase.
- **c.** Loop thresholds: 5 consecutive rejections for verify, 3 for review, judged before `ABORT`.
- **d.** Mechanical classification by default in `verify-red`, falling back to a lightweight model only when unclassifiable.

## 7. Facet Inheritance Summary

| Step | Inherited Builtin Facet | Project-Specific Delta |
|---|---|---|
| `triage` | `persona: research-digger` | Custom `instruction` and `output-contract` (ledger triage) |
| `port-test` | `development-core-write-tests`, `output-contract: test-report` | `write-tests-first` + upstream header, 1-node-1-file, 3-line machine output saved by `save-port-test-response` |
| `implement` | `mini-core` builtin (`persona: coder`) | Domain rules injected via `fraktor-porting-rules` knowledge and `fraktor-coding-rules` workflow rule |
| `equivalence-review` | `development-testing-reviewer`, `ai-antipattern` | `testing-review` + Pekko upstream equivalence criteria |
| `ledger-update` | `persona: coder` | Custom `instruction` and `output-contract` (ledger + `rollup.py`) |
| Loop judges | `persona: supervisor` | `loop-monitor-reviewers-fix` + human summary and latest system-step output |
