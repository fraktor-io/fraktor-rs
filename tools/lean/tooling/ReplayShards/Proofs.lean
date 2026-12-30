-- SPDX-License-Identifier: Apache-2.0
import ReplayShards.Funs
import ReplayShards.Spec

/-! The decisions of `tools/xtask/check-domain/src/replay_shards.rs` meet `ReplayShards.Spec` (#3430).
Each statement holds for every number of shards, and for every number, also one that no matrix has. -/

namespace ReplayShards.Proofs
open Aeneas Aeneas.Std Result check_domain.replay_shards ReplayShards.Spec

/-- The shard that `owner` names to the checks is the only shard of its job that runs the suite. -/
theorem owner_runs_alone (shard : Shard) (shards : Shards) (owner : Usize)
    (named : shards.owner = ok (some owner)) (number : Usize) :
    Runs (sibling shard number) shards ↔ number = owner := by
  cases shards <;> simp_all [Shards.owner, Runs, Shard.runs, sibling, eq_comm]

/-- A suite whose owner is in the matrix runs on exactly one shard of the matrix. -/
theorem owned_suite_runs_once (shard : Shard) (owner : Usize) (inside : InMatrix shard owner) :
    ∃! number, InMatrix shard number ∧ Runs (sibling shard number) (.One owner) := by
  refine ⟨owner, ⟨inside, (owner_runs_alone shard (.One owner) owner rfl owner).mpr rfl⟩, ?_⟩
  rintro number ⟨_, runs⟩
  exact (owner_runs_alone shard (.One owner) owner rfl number).mp runs

/-- An owner outside the matrix leaves the suite without a shard. -/
theorem owner_outside_runs_nowhere (shard : Shard) (owner number : Usize)
    (outside : ¬ InMatrix shard owner) (inside : InMatrix shard number) :
    ¬ Runs (sibling shard number) (.One owner) := fun runs =>
  outside ((owner_runs_alone shard (.One owner) owner rfl number).mp runs ▸ inside)

/-- A shard leaves a suite to another exactly when it does not run the suite and one other shard of the
matrix does. So a shard that leaves every suite to another may end without a test. -/
theorem leaves_to_another_iff (shard : Shard) (owner : Usize) :
    shard.leaves_to_another owner = ok true ↔
      ¬ Runs shard (.One owner) ∧ ∃! number, InMatrix shard number ∧ Runs (sibling shard number) (.One owner) := by
  have leaves : shard.leaves_to_another owner = ok true ↔ InMatrix shard owner ∧ owner ≠ shard.number := by
    unfold Shard.leaves_to_another InMatrix
    split <;> [split; skip] <;> simp_all
  have runs : Runs shard (.One owner) ↔ shard.number = owner := owner_runs_alone shard (.One owner) owner rfl _
  rw [leaves, runs]
  constructor
  · rintro ⟨inside, other⟩
    exact ⟨fun same => other same.symm, owned_suite_runs_once shard owner inside⟩
  · rintro ⟨other, number, ⟨inside, runs⟩, _⟩
    have same := (owner_runs_alone shard (.One owner) owner rfl number).mp runs
    exact ⟨same ▸ inside, fun equal => other equal.symm⟩

/-- Without an owner, every shard of the job runs the suite. -/
theorem no_owner_runs_everywhere (shard : Shard) (shards : Shards) (unnamed : shards.owner = ok none)
    (number : Usize) : Runs (sibling shard number) shards := by
  cases shards <;> simp_all [Shards.owner, Runs, Shard.runs]

/-- A shard takes a part of the tests exactly when the suite has no owner, and it is its own part. -/
theorem part_of_iff (shard : Shard) (shards : Shards) (number : Usize) :
    shard.part_of shards = ok (some number) ↔ shard.number = number ∧ shards.owner = ok none := by
  cases shards <;> simp [Shard.part_of, Shards.owner]

end ReplayShards.Proofs
