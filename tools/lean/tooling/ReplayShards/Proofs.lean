-- SPDX-License-Identifier: Apache-2.0
import ReplayShards.Funs
import ReplayShards.Spec

/-! The decisions of `tools/xtask/check-domain/src/replay_shards.rs` meet `ReplayShards.Spec` (#3430).
Each statement holds for every number, also one that no matrix has, and for every group. -/

namespace ReplayShards.Proofs
open Aeneas Aeneas.Std Result check_domain.replay_shards ReplayShards.Spec

/-- Every group has a shard, and the matrix has that shard. -/
theorem cached_shard_in_matrix (group : Group) :
    ∃ number, group.cached_shard = ok number ∧ InMatrix number := by
  cases group <;> simp [Group.cached_shard, InMatrix, CACHED_SHARDS]

/-- The shard of its group decides where a suite runs, whatever the table says about `quint`. -/
private theorem cached_runs (number owner : Usize) (suite : Suite)
    (named : suite.group.cached_shard = ok owner) :
    Shard.runs (.Cached number) suite.shards suite.group = ok (decide (owner = number)) := by
  simp [Shard.runs, Shard.owner, named]

/-- A shard of the matrix runs the suite. -/
theorem cached_complete (suite : Suite) : ∃ number, InMatrix number ∧ Runs (.Cached number) suite := by
  obtain ⟨owner, named, inside⟩ := cached_shard_in_matrix suite.group
  exact ⟨owner, inside, by simp [Runs, cached_runs owner owner suite named]⟩

/-- No two shards run the same suite. -/
theorem cached_unique (suite : Suite) (a b : Usize) (first : Runs (.Cached a) suite)
    (second : Runs (.Cached b) suite) : a = b := by
  obtain ⟨owner, named, _⟩ := cached_shard_in_matrix suite.group
  rw [Runs, cached_runs a owner suite named, ok.injEq, decide_eq_true_eq] at first
  rw [Runs, cached_runs b owner suite named, ok.injEq, decide_eq_true_eq] at second
  exact first.symm.trans second

/-- A number that the matrix does not have, such as 0 or 5, runs nothing. -/
theorem cached_outside_matrix (number : Usize) (suite : Suite) (outside : ¬ InMatrix number) :
    Shard.runs (.Cached number) suite.shards suite.group = ok false := by
  obtain ⟨owner, named, inside⟩ := cached_shard_in_matrix suite.group
  have other : owner ≠ number := fun same => outside (same ▸ inside)
  rw [cached_runs number owner suite named, decide_eq_false other]

/-- Every shard of the matrix has a group of its own, and no other number has one. -/
theorem cached_has_group_iff (number : Usize) :
    (∃ group, ∀ shards, Runs (.Cached number) ⟨shards, group⟩) ↔ InMatrix number := by
  constructor
  · rintro ⟨group, runs⟩
    by_contra outside
    have stopped := cached_outside_matrix number ⟨.Each, group⟩ outside
    exact absurd ((runs .Each).symm.trans stopped) (by simp)
  · intro inside
    have one_of : number = 1#usize ∨ number = 2#usize ∨ number = 3#usize ∨ number = 4#usize := by
      simp only [InMatrix, CACHED_SHARDS] at inside
      scalar_tac
    rcases one_of with rfl | rfl | rfl | rfl
    · exact ⟨.Remote, fun shards => cached_runs 1#usize 1#usize ⟨shards, .Remote⟩ rfl⟩
    · exact ⟨.Actor, fun shards => cached_runs 2#usize 2#usize ⟨shards, .Actor⟩ rfl⟩
    · exact ⟨.Persistence, fun shards => cached_runs 3#usize 3#usize ⟨shards, .Persistence⟩ rfl⟩
    · exact ⟨.Tools, fun shards => cached_runs 4#usize 4#usize ⟨shards, .Tools⟩ rfl⟩

/-- The suites of the four shards together are the whole table, for any table: none is lost, and none
runs twice. -/
theorem cached_shards_run_the_table (suites : List Suite) :
    (suites.filter (cachedRuns 1#usize) ++ (suites.filter (cachedRuns 2#usize) ++
      (suites.filter (cachedRuns 3#usize) ++ suites.filter (cachedRuns 4#usize)))).Perm suites := by
  induction suites with
  | nil => exact .nil
  | cons suite rest whole =>
    refine .trans ?_ (whole.cons suite)
    obtain ⟨shards, group⟩ := suite
    cases group <;>
      simp [cachedRuns, Shard.runs, Shard.owner, Group.cached_shard, Result.match.ok] <;>
      first
      | exact (List.perm_middle.append_left _).trans List.perm_middle
      | exact ((List.perm_middle.append_left _).append_left _).trans
          ((List.perm_middle.append_left _).trans List.perm_middle)

/-- The number of a shard does not matter for the owner of a suite. -/
private theorem owner_sibling (shard : Shard) (number : Usize) (suite : Suite) :
    (sibling shard number).owner suite.shards suite.group = shard.owner suite.shards suite.group := by
  cases shard <;> rfl

/-- The shard that `owner` names to the checks is the only shard of its job that runs the suite. -/
theorem owner_runs_alone (shard : Shard) (suite : Suite) (owner : Usize)
    (named : shard.owner suite.shards suite.group = ok (some owner)) (number : Usize) :
    Runs (sibling shard number) suite ↔ number = owner := by
  rw [← owner_sibling shard number suite] at named
  cases shard <;> simp only [Runs, Shard.runs, sibling] at named ⊢ <;> simp [named, eq_comm]

/-- Without an owner, every shard of the job runs the suite. -/
theorem no_owner_runs_everywhere (shard : Shard) (suite : Suite)
    (unnamed : shard.owner suite.shards suite.group = ok none) (number : Usize) :
    Runs (sibling shard number) suite := by
  rw [← owner_sibling shard number suite] at unnamed
  cases shard <;> simp only [Runs, Shard.runs, sibling] at unnamed ⊢ <;> simp [unnamed]

/-- Only the `quint` job splits the tests of a suite, and each of its shards takes its own part. -/
theorem part_of_iff (shard : Shard) (suite : Suite) (number : Usize) :
    shard.part_of suite.shards suite.group = ok (some number) ↔
      shard = .Live number ∧ suite.shards = .Each := by
  obtain ⟨shards, group⟩ := suite
  cases shard with
  | Live own => cases shards <;> simp [Shard.part_of, Shard.owner]
  | Cached own =>
    obtain ⟨owner, named, _⟩ := cached_shard_in_matrix group
    simp [Shard.part_of, Shard.owner, named]

/-- A `quint` shard runs a suite of one shard exactly when the table gives it that shard. -/
theorem live_one_iff (number owner : Usize) (group : Group) :
    Runs (.Live number) ⟨.One owner, group⟩ ↔ number = owner :=
  owner_runs_alone (.Live number) ⟨.One owner, group⟩ owner rfl number

end ReplayShards.Proofs
