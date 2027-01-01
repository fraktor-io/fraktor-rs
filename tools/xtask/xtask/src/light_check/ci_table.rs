// SPDX-License-Identifier: Apache-2.0
//! The checks of `scripts/check_pr.sh --full` that the light run can leave out, with the CI steps
//! that run each. `ci_table_test.rs` compares every row with the workflow files.

use super::changes::Changes;

/// A CI job that runs a check, and on which events. None runs on a Draft pull request.
#[derive(Clone, Copy, Debug)]
pub(super) struct Job {
  pub(super) workflow: &'static str,
  pub(super) id: &'static str,
  pub(super) ready_pr: bool,
  pub(super) merge_group: bool,
  /// ci.yml runs the job on a pull request only when it selects the job for the changed paths.
  pub(super) selected: bool,
}

const fn ready(id: &'static str) -> Job {
  Job { workflow: "ci.yml", id, ready_pr: true, merge_group: false, selected: false }
}

const fn selected(id: &'static str) -> Job {
  Job { selected: true, ..ready(id) }
}

const fn queued(id: &'static str) -> Job {
  Job { ready_pr: false, merge_group: true, ..ready(id) }
}

pub(super) const FAST_GATES: Job = Job { merge_group: true, ..ready("fast-gates") };
const FAST_GATES_AISLOP: Job = Job { merge_group: true, ..ready("fast-gates-aislop") };
const CHECK: Job = ready("check");
const CHECK_TESTS_WORKSPACE: Job = ready("check-tests-workspace");
const CHECK_LOOM: Job = ready("check-loom");
const CHECK_LINTS: Job = ready("check-lints");
const CHECK_LINTS_BUILD: Job = ready("check-lints-build");
const CHECK_TOOLS: Job = selected("check-tools");
const KERNEL_NO_STD: Job = selected("kernel-no-std");
const NO_STD_REENTRY: Job = selected("no-std-reentry");
const EXECUTION_HOST: Job = selected("execution-host-link-check");
const ID_ALLOCATOR: Job = ready("id-allocator");
const PREFLIGHT: Job = queued("merge-group-preflight");
const MERGE_GROUP_TESTS: Job = queued("merge-group-tests");
const LEAN_PROOFS: Job =
  Job { workflow: "lean-verify.yml", id: "verify", ready_pr: true, merge_group: true, selected: true };

impl Job {
  pub(super) fn describe(self) -> String {
    let events: Vec<_> = [(self.ready_pr, "ready PR"), (self.merge_group, "merge group")]
      .into_iter()
      .filter_map(|(runs, event)| runs.then_some(event))
      .collect();
    let when = if self.selected { ", when CI selects it for the change" } else { "" };
    format!("{} {} ({}{when})", self.workflow, self.id, events.join(", "))
  }
}

/// A documentation-only change touches none of them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Inputs {
  /// Every change that is not documentation only.
  Code,
  /// A crate of the root workspace, or what builds it.
  Product,
  /// `fraktor-stream-kernel` or a crate it depends on.
  StreamKernel,
}

impl Inputs {
  pub(super) fn touched(self, changes: &Changes) -> bool {
    !changes.docs_only
      && match self {
        | Self::Code => true,
        | Self::Product => changes.product,
        | Self::StreamKernel => changes.stream_kernel,
      }
  }
}

/// A cargo command of a check that no CI job runs, as `scripts/check_pr.sh --full` runs it.
#[derive(Clone, Copy, Debug)]
pub(super) struct LocalCheck {
  pub(super) env: Option<(&'static str, &'static str)>,
  pub(super) args: &'static [&'static str],
}

/// One check outside the light set.
#[derive(Clone, Copy, Debug)]
pub(super) struct HeavyCheck {
  pub(super) name: &'static str,
  pub(super) inputs: Inputs,
  /// The steps that run it, by the name GitHub reads: an unquoted ` #` in ci.yml ends the name.
  /// Empty when no CI job does, and then `local` must name its commands.
  pub(super) ci: &'static [(Job, &'static str)],
  pub(super) local: &'static [LocalCheck],
}

const fn left(name: &'static str, inputs: Inputs, ci: &'static [(Job, &'static str)]) -> HeavyCheck {
  HeavyCheck { name, inputs, ci, local: &[] }
}

pub(super) const HEAVY_CHECKS: &[HeavyCheck] = &[
  HeavyCheck {
    name: "cargo check fraktor-stream-kernel (no_std, thumbv7em)",
    inputs: Inputs::StreamKernel,
    ci: &[],
    local: &[
      LocalCheck {
        env: Some(("RUSTFLAGS", "-D warnings")),
        args: &["check", "--locked", "-p", "fraktor-stream-kernel", "--target", "thumbv7em-none-eabihf"],
      },
      LocalCheck {
        env: None,
        args: &[
          "check",
          "--locked",
          "-p",
          "fraktor-stream-kernel",
          "--features",
          "blocking-api",
          "--target",
          "thumbv7em-none-eabihf",
        ],
      },
    ],
  },
  left(
    "clippy of the other workspace crates and feature sets",
    Inputs::Product,
    &[(CHECK_LINTS_BUILD, "cargo clippy"), (CHECK_LINTS_BUILD, "cargo clippy (kernel crate alone,")],
  ),
  left(
    "tests the change does not name, of every workspace crate",
    Inputs::Product,
    &[(CHECK_TESTS_WORKSPACE, "Run workspace nextest shard"), (MERGE_GROUP_TESTS, "Run merge group test shard")],
  ),
  left(
    "feature tests (tokio port contracts, tracing logger, edge) and loom tests",
    Inputs::Product,
    &[
      (CHECK_TESTS_WORKSPACE, "cargo test (port contracts with tokio)"),
      (CHECK_TESTS_WORKSPACE, "cargo test (tracing logger)"),
      (CHECK_TESTS_WORKSPACE, "cargo test (edge client and gateway)"),
      (CHECK_LOOM, "kernel loom tests (#1915)"),
    ],
  ),
  left("doctests", Inputs::Product, &[(CHECK_LINTS_BUILD, "Workspace doctests")]),
  left(
    "cargo check without std and for wasm32",
    Inputs::Product,
    &[
      (CHECK_LINTS, "cargo check (no_std, thumbv7em)"),
      (CHECK_LINTS, "cargo check (no_std, thumbv7em, blocking waits)"),
      (CHECK_LINTS, "cargo check (no_std, edge client)"),
      (CHECK_LINTS_BUILD, "wasm32 compile gate (#1711)"),
    ],
  ),
  left(
    "no-test-support verify (#440)",
    Inputs::Product,
    &[
      (CHECK_LINTS_BUILD, "no-test-support dependency tree (#440)"),
      (CHECK_LINTS_BUILD, "no-test-support verify (#440)"),
    ],
  ),
  left(
    "crate dependency directions, execution hosts, kernel source tests manifest",
    Inputs::Code,
    &[
      (CHECK_LINTS, "actor Cargo dependency directions (#930)"),
      (CHECK_LINTS, "actor source dependency directions (#930)"),
      (CHECK_LINTS, "execution host definers carry links (#999)"),
      (CHECK_LINTS, "kernel source tests manifest (#1021)"),
    ],
  ),
  left("lock discipline trial", Inputs::Code, &[(CHECK_LINTS, "lock discipline trial (#1286,")]),
  left(
    "syn checker at the base, suppression comments",
    Inputs::Code,
    &[(CHECK_LINTS, "syn checker at the base"), (CHECK_LINTS, "No syn-check suppression comments")],
  ),
  left("cohesion.lock issues", Inputs::Code, &[(CHECK_LINTS, "syn checker"), (PREFLIGHT, "syn checker")]),
  left(
    "MBT replays are selected",
    Inputs::Code,
    &[(CHECK, "MBT replays are selected"), (CHECK_TOOLS, "MBT replays are selected")],
  ),
  left(
    "xtask clippy, tests and workflow replays",
    Inputs::Code,
    &[
      (CHECK_TOOLS, "Workflow replays"),
      (CHECK_TOOLS, "pull request readiness tests"),
      (CHECK_TOOLS, "xtask CLI and domain tests"),
      (CHECK_TOOLS, "Replay draft decisions"),
      (PREFLIGHT, "Workflow replays"),
    ],
  ),
  left(
    "tests of the other tools (domains, quint shards, syn-check)",
    Inputs::Code,
    &[
      (CHECK_TOOLS, "tool domain and correspondence tests (#1920)"),
      (CHECK_TOOLS, "quint shards domain (#2620)"),
      (CHECK_TOOLS, "quint shards differential (#2620)"),
      (CHECK_TOOLS, "syn-check tests"),
    ],
  ),
  left(
    "kernel tests without std, with blocking waits, and with coverage",
    Inputs::Product,
    &[
      (KERNEL_NO_STD, "kernel unit tests without std (#964)"),
      (KERNEL_NO_STD, "kernel test host (#1920)"),
      (KERNEL_NO_STD, "kernel unit tests with the blocking waits (#950)"),
      (KERNEL_NO_STD, "Count the clones per message with coverage"),
    ],
  ),
  left(
    "link checks",
    Inputs::Product,
    &[
      (KERNEL_NO_STD, "execution host link check (#946)"),
      (KERNEL_NO_STD, "embedded link check (#1013)"),
      (EXECUTION_HOST, "execution host link check (#946)"),
    ],
  ),
  left(
    "no-std reentry and wasm browser host",
    Inputs::Product,
    &[(NO_STD_REENTRY, "no-std reentry verify (#689)"), (NO_STD_REENTRY, "wasm browser host verify (#765)")],
  ),
  left(
    "id allocator model",
    Inputs::Code,
    &[(ID_ALLOCATOR, "cargo test (host)"), (ID_ALLOCATOR, "cargo test (armv5te under qemu-user)")],
  ),
  left("dependency licenses", Inputs::Code, &[(FAST_GATES_AISLOP, "Dependency licenses (#2675)")]),
  left("check:aislop", Inputs::Code, &[(FAST_GATES_AISLOP, "check:aislop")]),
  left(
    "Lean proofs (lake build and axioms)",
    Inputs::Code,
    &[(LEAN_PROOFS, "lake build and axioms (proofs against the regenerated Lean)")],
  ),
];

pub(crate) fn fast_gates_job() -> String {
  FAST_GATES.describe()
}

#[cfg(test)]
#[path = "ci_table_test.rs"]
mod tests;
