-- SPDX-License-Identifier: Apache-2.0
import MergeGroupSplit.Funs
import MergeGroupSplit.Spec

/-! The decisions of `tools/xtask/check-domain/src/merge_group_split.rs` meet `MergeGroupSplit.Spec`
(#2177). Sources: `everySuiteRanOnce` and `brokenSplitRunsNothing` of
`tools/xtask/specs/merge_group_split.qnt`, and `contractHolds` of
`tools/xtask/specs/boundary/shard_inventory_boundary.qnt`. -/

namespace MergeGroupSplit.Proofs
open Aeneas Aeneas.Std Result check_domain.merge_group_split MergeGroupSplit.Spec

/-- The four numbers and their counts, and that every other number has none. -/
theorem count_of_cases (number : Std.U32) :
    (∃ count, number.val = size count ∧ ShardCount.of number = ok (some count)) ∨
      ((∀ count, number.val ≠ size count) ∧ ShardCount.of number = ok none) := by
  unfold ShardCount.of
  split
  · exact .inl ⟨.Two, rfl, rfl⟩
  · exact .inl ⟨.Four, rfl, rfl⟩
  · exact .inl ⟨.Eight, rfl, rfl⟩
  · exact .inl ⟨.Sixteen, rfl, rfl⟩
  · rename_i two four eight sixteen
    refine .inr ⟨fun count same => ?_, rfl⟩
    cases count
    · exact two (UScalar.eq_of_val_eq same)
    · exact four (UScalar.eq_of_val_eq same)
    · exact eight (UScalar.eq_of_val_eq same)
    · exact sixteen (UScalar.eq_of_val_eq same)

theorem size_injective (a b : ShardCount) (same : size a = size b) : a = b := by
  cases a <;> cases b <;> simp_all [size]

/-- `ShardCount.of` accepts 2, 4, 8 and 16 and nothing else. -/
theorem count_of_iff (number : Std.U32) (count : ShardCount) :
    ShardCount.of number = ok (some count) ↔ number.val = size count := by
  rcases count_of_cases number with ⟨own, value, reads⟩ | ⟨other, reads⟩
  · rw [reads, value]
    constructor
    · intro same
      simp only [ok.injEq, Option.some.injEq] at same
      rw [same]
    · intro same
      rw [size_injective own count same]
  · rw [reads]
    constructor
    · intro same
      simp at same
    · intro same
      exact absurd same (other count)

/-- Any other number is refused and does not become another count. -/
theorem count_refused_iff (number : Std.U32) :
    ShardCount.of number = ok none ↔ ∀ count, number.val ≠ size count := by
  rcases count_of_cases number with ⟨own, value, reads⟩ | ⟨other, reads⟩
  · rw [reads]
    constructor
    · intro same
      simp at same
    · intro other
      exact absurd value (other own)
  · exact ⟨fun _ => other, fun _ => reads⟩

theorem count_number (count : ShardCount) :
    ∃ number, ShardCount.number count = ok number ∧ number.val = size count := by
  cases count <;> simp [ShardCount.number, size]

/-- `Shard.of` accepts exactly the numbers from 1 to the number of shards. -/
theorem shard_of_iff (number : Std.U32) (count : ShardCount) (shard : Shard) :
    Shard.of number count = ok (some shard) ↔
      1 ≤ number.val ∧ number.val ≤ size count ∧ shard.number = number := by
  obtain ⟨last, reads, value⟩ := count_number count
  obtain ⟨own⟩ := shard
  unfold Shard.of
  split
  · simp only [reads, bind_ok]
    split
    · simp only [ok.injEq, Option.some.injEq, Shard.mk.injEq]
      scalar_tac
    · simp only [ok.injEq, reduceCtorEq, false_iff]
      scalar_tac
  · simp only [ok.injEq, reduceCtorEq, false_iff]
    scalar_tac

/-- The placement is that of the specification, and exists for every suite and number of jobs. -/
theorem place_spec (suite : Suite) (count : ShardCount) :
    ∃ placement, place suite count = ok placement ∧ number? placement = shardOf count suite := by
  have placed : place suite count ⦃ placement => number? placement = shardOf count suite ⦄ := by
    unfold place layout
    cases count <;> cases suite <;> step* <;> simp only [number?, shardOf] <;>
      (repeat' split) <;>
      simp_all [namedShards, integrationShards, firstBuckets, size] <;> scalar_tac
  cases result : place suite count <;> simp_all

/-- A name goes to one of the named shards. -/
theorem name_in_range (count : ShardCount) (bucket : Std.U8) (shard : Nat)
    (h : shardOf count (.Named bucket) = some shard) : 1 ≤ shard ∧ shard ≤ namedShards count := by
  simp only [shardOf, Option.some.injEq] at h
  split at h <;> subst h
  · cases count <;> simp [namedShards, integrationShards, size]
  · cases count <;>
      simp only [namedShards, integrationShards, size, Nat.reduceSub, Nat.mod_one] <;> scalar_tac

/-- `integration` goes to shard 2 with two jobs, and else to one of the last ones. -/
theorem integration_in_range (count : ShardCount) (slot : Std.U8) (shard : Nat)
    (h : shardOf count (.Integration slot) = some shard) :
    1 ≤ shard ∧ shard ≤ size count ∧ (count ≠ .Two → namedShards count < shard) := by
  cases count <;>
    simp only [shardOf, namedShards, integrationShards, size, Option.some.injEq, Nat.reduceSub,
      ite_true, OfNat.ofNat_ne_zero, ite_false] at h ⊢ <;>
    subst h
  · simp
  · refine ⟨by scalar_tac, by scalar_tac, fun _ => by scalar_tac⟩
  · refine ⟨by scalar_tac, by scalar_tac, fun _ => by scalar_tac⟩
  · refine ⟨by scalar_tac, by scalar_tac, fun _ => by scalar_tac⟩

/-- The number of the job is one of `1..N`. -/
theorem in_range (count : ShardCount) (suite : Suite) (shard : Nat)
    (h : shardOf count suite = some shard) : 1 ≤ shard ∧ shard ≤ size count := by
  cases suite with
  | Lib =>
    simp only [shardOf, Option.some.injEq] at h
    subst h
    cases count <;> simp [size]
  | Held =>
    simp only [shardOf, Option.some.injEq] at h
    subst h
    cases count <;> simp [size]
  | Integration slot =>
    have ⟨low, high, _⟩ := integration_in_range count slot shard h
    exact ⟨low, high⟩
  | Named bucket =>
    have ⟨low, high⟩ := name_in_range count bucket shard h
    exact ⟨low, le_trans high (Nat.sub_le _ _)⟩
  | Other => simp [shardOf] at h

/-- Only a suite that no job can select is left without one. -/
theorem unsupported_iff (suite : Suite) (count : ShardCount) :
    place suite count = ok .Unsupported ↔ suite = .Other := by
  obtain ⟨placement, places, number⟩ := place_spec suite count
  rw [places]
  cases placement <;> cases suite <;> simp_all [number?, shardOf]

theorem runs_in_iff (names : Names) (count : ShardCount) (shard : Nat) (suite : TestTarget) :
    runsIn names count shard suite = true ↔ shardOf count (suiteOf names suite) = some shard := by
  obtain ⟨placement, places, number⟩ := place_spec (suiteOf names suite) count
  simp [runsIn, places, number, Result.match.ok]

/-- A supported suite runs in exactly one job, and the job is one of `1..N`. -/
theorem runs_in_exactly_one (names : Names) (count : ShardCount) (suite : TestTarget)
    (h : supported suite = true) :
    ∃ shard, 1 ≤ shard ∧ shard ≤ size count ∧
      ∀ other, runsIn names count other suite = true ↔ other = shard := by
  have placed : ∃ shard, shardOf count (suiteOf names suite) = some shard := by
    obtain ⟨owner, target, kind⟩ := suite
    cases kind <;> simp only [supported, suiteOf, Bool.false_eq_true] at h ⊢
    · exact ⟨_, rfl⟩
    · repeat' split
      all_goals exact ⟨_, rfl⟩
  obtain ⟨shard, number⟩ := placed
  have ⟨low, high⟩ := in_range count _ shard number
  refine ⟨shard, low, high, fun other => ?_⟩
  rw [runs_in_iff, number, Option.some.injEq]
  exact eq_comm

/-- An unsupported suite runs in no job, so the check has to stop on it. -/
theorem unsupported_runs_nowhere (names : Names) (count : ShardCount) (shard : Nat)
    (suite : TestTarget) (h : supported suite = false) :
    runsIn names count shard suite = false := by
  obtain ⟨owner, target, kind⟩ := suite
  rw [Bool.eq_false_iff, ne_eq, runs_in_iff]
  cases kind <;> simp_all [supported, suiteOf, shardOf]

/-- The suites of all `N` jobs add up to all suites, for any workspace. -/
theorem counts_add_up (names : Names) (count : ShardCount) (suites : List TestTarget)
    (h : ∀ suite ∈ suites, supported suite = true) :
    ∑ shard ∈ Finset.Icc 1 (size count), suites.countP (runsIn names count shard) =
      suites.length := by
  induction suites with
  | nil => simp
  | cons suite rest ih =>
    obtain ⟨own, low, high, runs⟩ := runs_in_exactly_one names count suite (h suite (by simp))
    have others := ih (fun other member => h other (by simp [member]))
    simp only [List.countP_cons, Finset.sum_add_distrib, others, runs, List.length_cons]
    simp [low, high]

/-- Without one of the jobs, the suites that it runs are lost: what is left adds up to less. -/
theorem lost_job_loses_its_suites (names : Names) (count : ShardCount) (lost : Nat)
    (suites : List TestTarget) (h : ∀ suite ∈ suites, supported suite = true)
    (inside : 1 ≤ lost ∧ lost ≤ size count)
    (runs : ∃ suite ∈ suites, runsIn names count lost suite = true) :
    ∑ shard ∈ (Finset.Icc 1 (size count)).erase lost, suites.countP (runsIn names count shard) <
      suites.length := by
  rw [← counts_add_up names count suites h, ← Finset.sum_erase_add _ _ (Finset.mem_Icc.mpr inside)]
  exact Nat.lt_add_of_pos_right (List.countP_pos_iff.mpr runs)

/-- Test targets with one name share a job, whatever their packages are. `--test` selects a name in
every package, so no executable is built for another job. -/
theorem one_name_one_shard (names : Names) (count : ShardCount) (a b : TestTarget)
    (ha : a.kind = .test) (hb : b.kind = .test) (same : a.target = b.target)
    (other : a.target ≠ "integration") (shard : Nat) :
    runsIn names count shard a = runsIn names count shard b := by
  simp [runsIn, suiteOf, ha, hb, ← same, other]

/-- The targets `integration` of one package share a job. A job that takes it from some packages
leaves the other packages out, so the same holds for all packages of a slot. -/
theorem one_slot_one_shard (names : Names) (count : ShardCount) (a b : TestTarget)
    (ha : a.kind = .test) (hb : b.kind = .test) (ia : a.target = "integration")
    (ib : b.target = "integration") (same : names.slot a.owner = names.slot b.owner) (shard : Nat) :
    runsIn names count shard a = runsIn names count shard b := by
  simp [runsIn, suiteOf, ha, hb, ia, ib, same]

/-- From four jobs on, the last ones run `integration` and nothing else, and the others run none of
it. -/
theorem integration_has_its_own_shards (names : Names) (count : ShardCount) (shard : Nat)
    (suite : TestTarget) (many : count ≠ .Two) (runs : runsIn names count shard suite = true) :
    namedShards count < shard ↔ suite.kind = .test ∧ suite.target = "integration" := by
  rw [runs_in_iff] at runs
  obtain ⟨owner, target, kind⟩ := suite
  have placed : suiteOf names ⟨owner, target, kind⟩ = .Integration (names.slot owner) ∧
        kind = .test ∧ target = "integration" ∨
      (∀ slot, suiteOf names ⟨owner, target, kind⟩ ≠ .Integration slot) ∧
        ¬(kind = .test ∧ target = "integration") := by
    cases kind <;> by_cases itself : target = "integration" <;>
      cases held : names.held target <;> simp [suiteOf, itself, held]
  generalize suiteOf names ⟨owner, target, kind⟩ = placement at runs placed
  rcases placed with ⟨rfl, test⟩ | ⟨other, test⟩
  · exact iff_of_true ((integration_in_range count _ shard runs).2.2 many) test
  · refine iff_of_false (Nat.not_lt.mpr ?_) test
    cases placement with
    | Integration slot => exact absurd rfl (other slot)
    | Named bucket => exact (name_in_range count bucket shard runs).2
    | Other => simp [shardOf] at runs
    | Lib =>
      simp only [shardOf, Option.some.injEq] at runs
      subst runs
      cases count <;> simp [namedShards, integrationShards, size]
    | Held =>
      simp only [shardOf, Option.some.injEq] at runs
      subst runs
      cases count <;> simp [namedShards, integrationShards, size]

/-- A name that a package outside of shard 1 has too goes to shard 2, whatever its hash is. -/
theorem held_runs_second (names : Names) (count : ShardCount) (suite : TestTarget)
    (test : suite.kind = .test) (other : suite.target ≠ "integration")
    (held : names.held suite.target = true) : runsIn names count 2 suite = true := by
  rw [runs_in_iff]
  simp [suiteOf, test, other, held, shardOf]

/-- `Complete` means that something was compared and that no difference was found. -/
theorem complete_iff (facts : SplitFacts) : split_verdict facts = ok .Complete ↔ whole facts := by
  obtain ⟨suites, missing, extra, twice, unsupported⟩ := facts
  unfold split_verdict whole
  dsimp only
  repeat' split
  all_goals simp only [ok.injEq, reduceCtorEq, false_iff, true_iff, not_and]
  all_goals scalar_tac

/-- Both inventories join exactly when each shard left one and none differs from its half. -/
theorem inventory_complete_iff (facts : InventoryFacts) :
    inventory_verdict facts = ok .Complete ↔ joinable facts := by
  obtain ⟨absent, unplanned, missing⟩ := facts
  unfold inventory_verdict joinable
  dsimp only
  repeat' split
  all_goals simp only [ok.injEq, reduceCtorEq, false_iff, true_iff, not_and]
  all_goals scalar_tac

/-- A lost artifact is named as such, whatever else differs. -/
theorem inventory_absent_iff (facts : InventoryFacts) :
    inventory_verdict facts = ok .Absent ↔ 0 < facts.absent.val := by
  obtain ⟨absent, unplanned, missing⟩ := facts
  unfold inventory_verdict
  dsimp only
  repeat' split
  all_goals simp only [ok.injEq, reduceCtorEq, false_iff, true_iff]
  all_goals scalar_tac

/-- The verdict exists for all counts. -/
theorem inventory_verdict_total (facts : InventoryFacts) :
    ∃ verdict, inventory_verdict facts = ok verdict := by
  unfold inventory_verdict
  repeat' split
  all_goals exact ⟨_, rfl⟩

/-- Two whole halves have every suite of the workspace, each in one inventory only, and nothing
else. So the joined inventory is the one that a build of the whole workspace would give. -/
theorem whole_halves_are_the_workspace (names : Names) (suites first second : List TestTarget)
    (h : ∀ suite ∈ suites, supported suite = true)
    (one : wholeHalf names suites 1 first) (two : wholeHalf names suites 2 second) :
    (∀ suite, suite ∈ first ++ second ↔ suite ∈ suites) ∧
      ∀ suite, ¬(suite ∈ first ∧ suite ∈ second) := by
  constructor
  · intro suite
    rw [List.mem_append, one suite, two suite]
    constructor
    · rintro (⟨member, _⟩ | ⟨member, _⟩) <;> exact member
    · intro member
      obtain ⟨shard, low, high, runs⟩ := runs_in_exactly_one names .Two suite (h suite member)
      simp only [size] at high
      have : shard = 1 ∨ shard = 2 := by scalar_tac
      rcases this with rfl | rfl
      · exact .inl ⟨member, (runs 1).mpr rfl⟩
      · exact .inr ⟨member, (runs 2).mpr rfl⟩
  · rintro suite ⟨inFirst, inSecond⟩
    have ⟨member, runsFirst⟩ := (one suite).mp inFirst
    have ⟨_, runsSecond⟩ := (two suite).mp inSecond
    obtain ⟨shard, _, _, runs⟩ := runs_in_exactly_one names .Two suite (h suite member)
    have := (runs 1).mp runsFirst
    have := (runs 2).mp runsSecond
    scalar_tac

end MergeGroupSplit.Proofs
