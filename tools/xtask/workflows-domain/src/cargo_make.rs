// SPDX-License-Identifier: Apache-2.0
//! The root cargo-make task and converted workflow step policy.

/// One fixed root task: its name and ordered cargo arguments.
pub struct Task {
  /// The task key in `Makefile.toml`.
  pub name: &'static str,
  /// The reviewed cargo arguments in order.
  pub args: &'static [&'static str],
}

/// One converted workflow step bound to a root task and the digest of its whole mapping.
pub struct Step {
  /// Workflow file under `.github/workflows`.
  pub workflow: &'static str,
  /// Job key in that workflow.
  pub job:      &'static str,
  /// Step name in that job.
  pub name:     &'static str,
  /// Task key in `TASKS`.
  pub task:     &'static str,
  /// Digest of the reviewed step mapping, excluding any action revision.
  pub digest:   &'static str,
}

/// Every reviewed root task. Paths under `${RUNNER_TEMP}` are expanded by cargo-make from the
/// runner.
pub const TASKS: &[Task] = &[
  Task {
    name: "ci-check-workflows-download",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "xtask",
      "--",
      "check-workflows",
      "--download",
    ],
  },
  Task {
    name: "ci-line-count",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "--bin",
      "line-count",
      "--",
      "${RUNNER_TEMP}/loc.json",
    ],
  },
  Task {
    name: "ci-line-count-badges",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "--bin",
      "loc-badges",
      "--",
      "${RUNNER_TEMP}/tokei/loc.json",
      "${RUNNER_TEMP}/badges",
    ],
  },
  Task {
    name: "ci-cargo-mutants-baseline",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "xtask",
      "--",
      "cargo-mutants",
      "baseline",
    ],
  },
  Task {
    name: "ci-cargo-mutants-plan",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "xtask",
      "--",
      "cargo-mutants",
      "plan",
    ],
  },
  Task {
    name: "ci-cargo-mutants-shard",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "xtask",
      "--",
      "cargo-mutants",
      "shard",
    ],
  },
  Task {
    name: "ci-cargo-mutants-aggregate",
    args: &[
      "run",
      "--locked",
      "--manifest-path",
      "tools/xtask/Cargo.toml",
      "-p",
      "xtask",
      "--",
      "cargo-mutants",
      "aggregate",
    ],
  },
];

/// Every converted step, bound once to its task and mapping digest.
pub const STEPS: &[Step] = &[
  Step {
    workflow: "ci.yml",
    job:      "check-tests",
    name:     "Download nextest archive",
    task:     "ci-check-workflows-download",
    digest:   "50e897066918e3419b5cd05a0cb7aa005948a951e1009334723e230bc4b1df63",
  },
  Step {
    workflow: "line-count.yml",
    job:      "line-count",
    name:     "Count lines and write step summary",
    task:     "ci-line-count",
    digest:   "a6b6b92d5f203ce304d6a9a9fccf65b6b6a2a3606265faa5c56f014f22886fae",
  },
  Step {
    workflow: "line-count.yml",
    job:      "publish-badges",
    name:     "Render badges",
    task:     "ci-line-count-badges",
    digest:   "f19e519cdf28c771bc56c264f7e396593ed9a9d0b50296ad3d22b92d67cddaf9",
  },
];

/// The first part of a fixed task that differs from the reviewed Makefile.
pub enum MakefileFault {
  /// The file has unsupported keys or tasks.
  Fields,
  /// The built-in cargo-make tasks are enabled.
  CoreTasks,
  /// The task could run once per workspace member.
  Workspace,
  /// The task lacks the required Cargo executable.
  Command,
  /// The task has different, missing, or reordered arguments.
  Arguments,
}

/// Diagnose a Makefile that does not define exactly the fixed task at the workspace root.
pub fn makefile_fault(
  fields: bool,
  skip_core: bool,
  root_only: bool,
  cargo: bool,
  args: bool,
) -> Option<MakefileFault> {
  match (fields, skip_core, root_only, cargo, args) {
    | (false, ..) => Some(MakefileFault::Fields),
    | (_, false, ..) => Some(MakefileFault::CoreTasks),
    | (_, _, false, ..) => Some(MakefileFault::Workspace),
    | (_, _, _, false, _) => Some(MakefileFault::Command),
    | (_, _, _, _, false) => Some(MakefileFault::Arguments),
    | (true, true, true, true, true) => None,
  }
}
