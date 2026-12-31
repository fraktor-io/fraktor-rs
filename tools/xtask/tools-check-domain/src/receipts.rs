// SPDX-License-Identifier: Apache-2.0
//! Whether the shards of `check-tools` together ran everything that the job has to run: its steps,
//! and the parts of the step that every shard runs. The rules are those of
//! `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`.

/// How the plan of a run compares with what `check-tools` has to run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlanVerdict {
  Complete,
  /// The plan names no shard for a step or a part.
  Unnamed,
  /// The plan names something that `check-tools` does not have.
  Unknown,
  /// The matrix does not have the shard of a step or a part.
  Outside,
}

/// Names the first reason against a plan. `owners` has the shard of each step and part, or `None`
/// when the plan names none. `unknown` counts the other names in the plan.
pub fn plan_verdict(owners: &[Option<u32>], unknown: usize, shards: u32) -> PlanVerdict {
  if !all_named(owners) {
    PlanVerdict::Unnamed
  } else if unknown > 0 {
    PlanVerdict::Unknown
  } else if !all_inside(owners, shards) {
    PlanVerdict::Outside
  } else {
    PlanVerdict::Complete
  }
}

/// Whether a shard leaves a receipt: each of its steps succeeded, and it ran exactly its parts. A
/// shard does not judge whether the matrix has the shards of the others. `check` does.
pub fn leaves_receipt(plan: PlanVerdict, succeeded: &[bool], ran_its_parts: bool) -> bool {
  match plan {
    | PlanVerdict::Unnamed | PlanVerdict::Unknown => false,
    | PlanVerdict::Complete | PlanVerdict::Outside => ran_its_parts && all_true(succeeded),
  }
}

/// Whether `check` accepts the receipts. `matching` says for each shard of the matrix whether its
/// receipt is there and lists what the plan gives it.
pub fn accepts_receipts(plan: PlanVerdict, matching: &[bool]) -> bool {
  match plan {
    | PlanVerdict::Complete => all_true(matching),
    | PlanVerdict::Unnamed | PlanVerdict::Unknown | PlanVerdict::Outside => false,
  }
}

fn all_named(owners: &[Option<u32>]) -> bool {
  let mut all = true;
  let mut i = 0;
  while i < owners.len() {
    all = all && owners[i].is_some();
    i += 1;
  }
  all
}

/// Whether the matrix has the shard. Without a name there is nothing to look for.
fn is_inside(owner: Option<u32>, shards: u32) -> bool {
  match owner {
    | Some(shard) => 1 <= shard && shard <= shards,
    | None => true,
  }
}

fn all_inside(owners: &[Option<u32>], shards: u32) -> bool {
  let mut all = true;
  let mut i = 0;
  while i < owners.len() {
    all = all && is_inside(owners[i], shards);
    i += 1;
  }
  all
}

fn all_true(flags: &[bool]) -> bool {
  let mut all = true;
  let mut i = 0;
  while i < flags.len() {
    all = all && flags[i];
    i += 1;
  }
  all
}

#[cfg(test)]
mod tests {
  use super::{accepts_receipts, leaves_receipt, plan_verdict, PlanVerdict};

  #[test]
  fn a_plan_is_complete_only_with_a_shard_of_the_matrix_for_each_name() {
    for (owners, unknown, shards, expected) in [
      (&[][..], 0, 1, PlanVerdict::Complete),
      (&[Some(1), Some(4)], 0, 4, PlanVerdict::Complete),
      (&[Some(1), Some(5)], 0, 4, PlanVerdict::Outside),
      (&[Some(0)], 0, 4, PlanVerdict::Outside),
      (&[Some(1)], 0, 0, PlanVerdict::Outside),
      (&[Some(0), None], 1, 4, PlanVerdict::Unnamed),
      (&[Some(5)], 1, 4, PlanVerdict::Unknown),
      (&[Some(u32::MAX)], 0, u32::MAX, PlanVerdict::Complete),
    ] {
      assert_eq!(plan_verdict(owners, unknown, shards), expected, "{owners:?} {unknown} {shards}");
    }
  }

  #[test]
  fn a_receipt_needs_a_named_plan_every_step_and_every_part() {
    for plan in [PlanVerdict::Complete, PlanVerdict::Outside] {
      assert!(leaves_receipt(plan, &[true, true], true) && leaves_receipt(plan, &[], true));
      assert!(!leaves_receipt(plan, &[true, false], true) && !leaves_receipt(plan, &[true], false));
    }
    for plan in [PlanVerdict::Unnamed, PlanVerdict::Unknown] {
      assert!(!leaves_receipt(plan, &[true], true));
    }
  }

  #[test]
  fn check_needs_the_receipt_of_each_shard_and_a_complete_plan() {
    assert!(accepts_receipts(PlanVerdict::Complete, &[true, true]));
    assert!(!accepts_receipts(PlanVerdict::Complete, &[false, true]));
    for plan in [PlanVerdict::Unnamed, PlanVerdict::Unknown, PlanVerdict::Outside] {
      assert!(!accepts_receipts(plan, &[true, true]));
    }
  }
}
