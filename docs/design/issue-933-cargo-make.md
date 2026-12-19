# cargo-make as the single entry point of workflow steps (#933)

English | [日本語](issue-933-cargo-make.ja.md)

Status: decided by the owner on #933 (2026-12-18). Stage 1 converts the steps that call xtask on one line.

## 1. Decision

A workflow step runs one line, `cargo make <task>`. The task lives in the root `Makefile.toml` and holds a fixed command with fixed arguments; the step passes none. `Makefile.toml` holds no decision: no branch, loop, condition, script or function. A step that needs a decision calls xtask, where pure decisions live in a `*-domain` crate with a Lean 4 proof, state transitions in Quint, and the CLI is replayed 1:1 by MBT with a negative control.

## 2. What `xtask check-workflows` enforces

`check-workflows` reads `Makefile.toml`, the cargo-make action and every workflow whenever it validates the workflows: in every CI run of the `check` job, and in the fast gates when `tools/xtask` or `Makefile.toml` changed or the Python gate is selected (a change under `.github/` selects it). xtask parses the TOML and YAML and names what it read with small enums; the decisions are functions of `workflows_domain::cargo_make`.

| Decision | Rejects |
|---|---|
| `field_fault(table, key, value)` | A top-level key other than `config` and `tasks`, a table nested in a task, a `[config]` key other than `skip_core_tasks`, `default_to_workspace` and the three `skip_*_env_info` probes, a non-boolean flag, `skip_core_tasks` not `true`, `default_to_workspace` not `false`, a task key other than `description`, `command` and `args` (so `script`, `condition`, `run_task`, `dependencies`, `env`, `cwd` and platform overrides), and a `command` other than `cargo`. |
| `makefile_fault` | After the field faults, a missing `skip_core_tasks` or `default_to_workspace`, and a task without a `command` field. cargo-make runs nothing for such a task and succeeds, and a checker that joined `command` and `args` into one line would still read `cargo run ...` after `cargo` moved into `args`; so the field is required and the two are compared apart. |
| `argument_allowed(actual, reviewed)` | An argument whose kind differs from the reviewed argument at its position. Only fixed text and `${RUNNER_TEMP}/<path>` are accepted, and the runner path only where the reviewed task has one, so `${OTHER_SUBCOMMAND}`, `${@}` and `@@` functions are rejected. |
| `invocation_fault` | A step under a reviewed name whose `run` is not the one line `cargo make <its task>`: no `run` at all (an action under the name), a second line, a doubled or trailing space, another command, another task, or arguments. The step is found by its name before its `run` is read. |

Beyond these decisions, the CLI compares data with the reviewed contract.

- `cargo_make::TASKS` holds each reviewed task with its xtask subcommand and arguments, path templates included. A task's `command` must be `cargo` and its `args` exactly `cargo_make::XTASK` followed by these, compared apart from the command and in order, so a task cannot run another check under its reviewed name.
- `cargo_make::STEPS` binds each converted step (workflow, job, step name) to its task and to the digest of its whole mapping, which pins its condition, failure policy, id and environment. The step must appear once in its job, after one bare `uses: ./.github/actions/cargo-make` step. A step outside `STEPS` that calls `cargo make`, `cargo +<toolchain> make`, `cargo-make` or `makers` is rejected.
- `cargo_make::ACTION` is the digest of the parsed `.github/actions/cargo-make/action.yml`, so the pinned action revision, the version and `fallback: none` cannot change unreviewed.
- These checks run before the parity check between `ci.yml` and `scripts/check_pr.sh`, which then treats a converted step as its reviewed argument array.

Evidence:

- Lean 4: `tools/lean/WorkflowsPolicy.lean` defines each decision's table independently of the Rust code (`fieldSpec`, `argumentSpec`, `invocationSpec`) and proves the extraction computes it for every input, plus `other_key_rejected`, `other_table_rejected`, `missing_command_rejected`, `missing_run_rejected`, `substitution_rejected`, `second_command_rejected`, `doubled_space_rejected` and `reviewed_task_accepted`, each derived from the general theorem. The extracted functions are plain matches with no monadic bind.
- Quint: the `make-*` states of `tools/xtask/specs/workflows_policy.qnt` (script, core tasks, workspace, shell, rebound task, substitution, second command, spacing, unpinned action, missing command, missing run).
- MBT: `tools/xtask/tests/workflows_policy_mbt.rs` replays each state against the real `check-workflows` and checks the diagnostic line. The negative controls `rejects_scripted_makefile`, `rejects_rebound_task`, `rejects_missing_command` and `rejects_missing_run` stand for a checker that lets a script through, trusts a task's name, rebuilds a command line from `command` and `args` together, or skips a step without `run` before reading its name, and must diverge at states 27, 31, 36 and 37.
- `tools/xtask/xtask/tests/workflows.rs` rejects each field, argument, invocation, step setting and action change with its diagnostic, and runs the ARM64 installer against a stand-in `curl` to show it refuses a failed download or a changed archive before it unpacks anything.

## 3. Installing cargo-make

`.github/actions/cargo-make` installs cargo-make 0.37.24 and never builds it from source.

- On X64 the pinned `taiki-e/install-action` downloads the upstream release binary, checks it against the digest the action pins for this version, and runs with `fallback: none`, so a missing binary fails the step.
- cargo-make publishes no Linux ARM64 binary, and the self-hosted pools hold ARM64 runners that are rebuilt for every job (their names carry a timestamp). On ARM64, `xtask install-cargo-make` downloads the cargo-quickinstall build `cargo-make-0.37.24-aarch64-unknown-linux-musl.tar.gz`, checks it against `cargo_make::ARM64_SHA256` before it unpacks it, and fails on a missing or changed archive. This repository reviewed the archive by its digest; it did not verify the quickinstall signature.
- On another architecture neither step runs, and the first `cargo make` step fails.
- Baking cargo-make into the self-hosted images would remove the download from every job; it is tracked in #1470.

Locally, install the same version with `cargo install cargo-make --version 0.37.24 --locked`.

`Makefile.toml` sets `skip_git_env_info`, `skip_rust_env_info` and `skip_crate_env_info`. No task reads the variables those probes fill. Locally, `cargo make md-links` took 0.90 s with the probes and 0.57 s without them, against 0.53 s for `cargo run` alone.

## 4. Output

cargo-make writes its own log lines to stdout. `--quiet` and `--silent` also discard the task's output, so neither helps. A step that redirects stdout into a file stays on `cargo run` until xtask writes that file itself. In stage 1 this is `check-verify ... >> "$GITHUB_OUTPUT"` in the `check` job.

## 5. Stage 1

Stage 1 converts the steps whose whole `run` is one `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- <subcommand>` line and that run in PR CI. It lands in two PRs, each with its checker, proofs, replays and regression cases.

- **1a.** The Docs link check on GitHub's hosted X64 runner, with the X64 installer, the shared model of `workflows_domain::cargo_make` and the whole checker.
- **1b.** The ARM64 installer (`xtask install-cargo-make`) and the nine steps of the self-hosted `check-tests`, `check-lints` and `check` jobs, with their bindings, receipts and parity.

| PR | Job | Step | Task |
|---|---|---|---|
| 1a | `docs-ci.yml` `docs-hygiene` | `Markdown links (#1124)` | `md-links` |
| 1b | `ci.yml` `check-tests` | `Download nextest archive` | `check-workflows-download` |
| 1b | | `install-nextest` | `install-nextest` |
| 1b | | `check-inventory` | `check-inventory` |
| 1b | | `check-run` | `check-run` |
| 1b | | `Record tests evidence` | `check-workflows-receipt-tests` |
| 1b | `ci.yml` `check-lints` | `Workspace doctests` | `check-workflows-doctests` |
| 1b | | `Record lints evidence` | `check-workflows-receipt-lints` |
| 1b | `ci.yml` `check` | `Validate workflow and dependencies` | `check-workflows-needs` |
| 1b | | `Publish verified completion` | `check-workflows-publish` |

Each of these jobs runs `./.github/actions/cargo-make`, with no condition and no failure policy, once before its first `cargo make` step, and `cargo_make::STEPS` pins each converted step's whole mapping.

## 6. Later stages

Each stage is one issue, a sub-issue of #933, sized for one PR of at most 8 points that leaves CI green on its own. A stage that runs a Python script depends on stage 2. Steps that must change together stay together (the two fast-gates jobs), a stage that makes a script call cargo make also installs cargo-make in every caller of that script (stage 12 before stage 13), and workflows with separate trust boundaries (trusted readiness build, Draft promotion, merge operations, the required gate) get their own stage.

| Stage | Issue | Scope | Points | Depends on |
|---|---|---|---|---|
| 2 | #1431 | decide and enforce how cargo-make tasks run the existing Python scripts | 5 | - |
| 3 | #1434 | let check-verify write its own step output and run it through cargo make | 3 | - |
| 4 | #1436 | run the dependency direction and crate boundary checks of check-lints through cargo make | 3 | #1431 |
| 5 | #1438 | move the binary discovery of fsm-timer-scan-coverage into xtask and run the job through cargo make | 5 | - |
| 6 | #1439 | run the xtask replay steps of check-tests through cargo make with their test selection | 5 | #1431 |
| 7 | #1440 | run the PR readiness tests through cargo make in pr-ci-jobs and pr-readiness-tests.yml | 5 | #1431 |
| 8 | #1441 | build the trusted PR readiness binary through cargo make | 5 | - |
| 9 | #1442 | run Draft Ready promotion through cargo make | 3 | - |
| 10 | #1443 | run the Linux coverage workflow through cargo make | 3 | - |
| 11 | #1444 | run the line count workflow through cargo make | 3 | #1431 |
| 12 | #1445 | call the cargo-make tasks from the local check scripts | 5 | - |
| 13 | #1446 | run the fast-gates job of ci.yml and main-smoke.yml through cargo make together | 8 | #1431, #1445 |
| 14 | #1447 | run the remaining check-tests steps through cargo make | 8 | #1431, #1439 |
| 15 | #1448 | run the remaining check-lints steps through cargo make | 8 | #1431, #1436 |
| 16 | #1449 | run the docs-check job and the remaining Docs CI steps through cargo make | 5 | #1431 |
| 17 | #1450 | run the quint and quint-parts jobs of ci.yml through cargo make | 5 | #1431 |
| 18 | #1451 | run the no_std and id-allocator jobs of ci.yml through cargo make | 5 | #1431 |
| 19 | #1452 | run the link check jobs of ci.yml through cargo make | 5 | #1431 |
| 20 | #1454 | run the condition-one-coverage job through cargo make | 3 | #1431 |
| 21 | #1455 | install cargo-make on Windows and run the windows job through cargo make | 3 | - |
| 22 | #1456 | run the cargo-mutants and bug-pr-mbt jobs of ci.yml through cargo make | 5 | #1431 |
| 23 | #1457 | run quint-verify.yml through cargo make | 8 | #1431 |
| 24 | #1458 | run quint-result-record.yml and quint-net.yml through cargo make | 3 | #1431 |
| 25 | #1459 | run the target selection and extraction of lean-verify.yml through cargo make | 5 | #1431 |
| 26 | #1460 | run the proof execution of lean-verify.yml through cargo make | 5 | #1459 |
| 27 | #1461 | run security.yml, codspeed.yml and bench-actor-compare.yml through cargo make | 5 | #1431 |
| 28 | #1462 | run fuzz.yml and spec-port-gaps.yml through cargo make | 3 | #1431 |
| 29 | #1463 | run the requirements trace workflows through cargo make | 3 | #1431 |
| 30 | #1464 | run ignored-tests.yml through cargo make | 3 | #1431 |
| 31 | #1465 | run sonarqube-cloud.yml through cargo make | 3 | - |
| 32 | #1466 | run ledger-domain-differential.yml through cargo make | 3 | #1431 |
| 33 | #1467 | run merge-line.yml and merge-group-sweep.yml through cargo make | 8 | #1431 |
| 34 | #1468 | run the main PR CI gate through cargo make | 5 | - |
| 35 | #1469 | remove the shell step of pr-review-signal.yml | 2 | - |
| 36 | #1477 | run bug-pr-mbt.yml through cargo make | 3 | #1431 |

Baking cargo-make into the self-hosted runner images is #1470.

## 7. Run time

Stage 1a changes only the hosted Docs job, compared as in step 6 below. The rest of this section applies to stage 1b.

A Draft PR skips `check-tests`, `check-lints` and `check`, so the stage 1 steps first run when the PR is Ready. One Ready run inside the old range cannot rule out an increase, so the comparison follows these rules.

1. For each compared run, keep the job ids, the runner name and architecture of each job, the pool, the commit and attempt, the cache hits, the test counts and the conclusions.
2. Record the install step's time and path (X64 action or ARM64 archive) in each job separately.
3. Compare the nine changed steps with the same steps of the base runs, then each job including setup and cleanup, then their sum. Report the critical-path time and the queue delay separately.
4. Check the receipts, `full-check=true` and that no work was skipped.
5. Compare only runs with the same architecture per job, cache state and workload. Repeat base and head runs until each architecture has at least three of each, and report medians, ranges and deltas. A comparison without matching runs is inconclusive.
6. Compare the hosted Docs job separately.

Base runs so far, on the self-hosted `fraktor-pr` pool (Ready PR runs 50335981459, 50358614149 and 50358633340, which mix ARM64 and X64 slots and different heads):

| Job | Seconds | Steps that stage 1 changes (s) |
|---|---|---|
| `check-tests` | 604, 622, 645 | download 14 to 15, `install-nextest` 0 to 1, `check-inventory` 274 to 311, `check-run` 172 to 178, receipt 0 |
| `check-lints` | 439, 243, 372 | doctests 23 to 43, receipt 0 to 1 |
| `check` | 20, 25, 18 | validation 8 to 13, publish 0 |
| sum | 1,063, 890, 1,035 | |

Hosted `Docs public hygiene` on main: 30 to 37 s, of which `md-links` 17 to 24 s.
