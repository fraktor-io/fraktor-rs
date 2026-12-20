// SPDX-License-Identifier: Apache-2.0
//! The root task policy used by the workflow checker.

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

/// Every reviewed root task must exist, and the root must define no other task.
pub fn exact_tasks(download: bool, needs: bool, gates: bool, extra: bool) -> bool {
  download && needs && gates && !extra
}

/// Cargo-make stores trailing arguments separately from the arguments passed to Cargo.
pub fn fixed_call(extra: bool, bound: bool) -> bool {
  !extra && bound
}
