-- SPDX-License-Identifier: Apache-2.0
import Aeneas
import EvidenceAudit.Funs

/-! Formal proofs for `xtask-domain` Stage 1b evidence auditing and stage filtering
(`tools/xtask/xtask-domain/src/evidence_policy.rs`, #821). -/

open Aeneas Aeneas.Std Result

namespace xtask_domain

/-- `event_stage_valid` holds iff the pair is `(PullRequest, Draft | Ready)` or `(MergeGroup, Group)`. -/
theorem event_stage_valid_iff (e : evidence_policy.EventKind) (s : evidence_policy.StageKind) :
    evidence_policy.event_stage_valid e s = ok true ↔
      (e = .PullRequest ∧ (s = .Draft ∨ s = .Ready)) ∨ (e = .MergeGroup ∧ s = .Group) := by
  cases e <;> cases s <;> simp [evidence_policy.event_stage_valid]

/-- `is_bound` always succeeds with a boolean result. -/
theorem is_bound_total (f : evidence_policy.BindingFacts) :
    ∃ b : Bool, evidence_policy.is_bound f = ok b := by
  rcases f with ⟨eq, ev, st, run, att, dist, src⟩
  cases eq with
  | false => exact ⟨false, rfl⟩
  | true =>
    by_cases hr : run = 0#u64
    · exact ⟨false, by simp [evidence_policy.is_bound, hr]⟩
    · by_cases ha : att = 0#u32
      · exact ⟨false, by simp [evidence_policy.is_bound, hr, ha]⟩
      · cases dist with
        | false => exact ⟨false, by simp [evidence_policy.is_bound, hr, ha]⟩
        | true =>
          have hbound : evidence_policy.is_bound ⟨true, ev, st, run, att, true, src⟩ =
              evidence_policy.event_stage_valid ev st := by
            simp [evidence_policy.is_bound, hr, ha]
          rw [hbound]
          cases ev <;> cases st <;> exact ⟨_, rfl⟩

/-- `is_bound` holds iff the two bindings match, `run` and `attempt` are non-zero, `base ≠ head`,
and the `(event, stage)` pair is valid. -/
theorem is_bound_iff (f : evidence_policy.BindingFacts) :
    evidence_policy.is_bound f = ok true ↔
      f.equal = true ∧ f.run ≠ 0#u64 ∧ f.attempt ≠ 0#u32 ∧ f.base_distinct_head = true ∧
        evidence_policy.event_stage_valid f.event f.stage = ok true := by
  rcases f with ⟨eq, ev, st, run, att, dist, _⟩
  cases eq with
  | false => simp [evidence_policy.is_bound]
  | true =>
    by_cases hr : run = 0#u64
    · simp [evidence_policy.is_bound, hr]
    · by_cases ha : att = 0#u32
      · simp [evidence_policy.is_bound, hr, ha]
      · cases dist <;> simp [evidence_policy.is_bound, hr, ha]

/-- `is_binding_valid` holds iff `is_bound` holds and the source commit matches the event's rule
(`DistinctFromBaseAndHead` for `PullRequest`, `Absent` for `MergeGroup`). -/
theorem is_binding_valid_iff (f : evidence_policy.BindingFacts) :
    evidence_policy.is_binding_valid f = ok true ↔
      evidence_policy.is_bound f = ok true ∧
        ((f.event = .PullRequest ∧ f.source = .DistinctFromBaseAndHead) ∨
         (f.event = .MergeGroup ∧ f.source = .Absent)) := by
  obtain ⟨b, hb⟩ := is_bound_total f
  unfold evidence_policy.is_binding_valid
  rw [hb, bind_ok]
  cases b with
  | false => simp
  | true =>
    clear hb
    rcases f with ⟨_, ev, _, _, _, _, src⟩
    cases ev <;> cases src <;> simp

/-- Any valid run binding is bound. -/
theorem is_binding_valid_implies_bound (f : evidence_policy.BindingFacts)
    (h : evidence_policy.is_binding_valid f = ok true) :
    evidence_policy.is_bound f = ok true :=
  ((is_binding_valid_iff f).mp h).1

/-- A valid `pull_request` binding requires a `source` distinct from both `base` and `head`. -/
theorem is_binding_valid_pr_requires_distinct_source (f : evidence_policy.BindingFacts)
    (hev : f.event = .PullRequest)
    (h : evidence_policy.is_binding_valid f = ok true) :
    f.source = .DistinctFromBaseAndHead := by
  have hvalid := ((is_binding_valid_iff f).mp h).2
  rcases hvalid with ⟨_, hsrc⟩ | ⟨hmg, _⟩
  · exact hsrc
  · rw [hev] at hmg
    cases hmg

/-- A valid `merge_group` binding requires `source = Absent`. -/
theorem is_binding_valid_merge_group_forbids_source (f : evidence_policy.BindingFacts)
    (hev : f.event = .MergeGroup)
    (h : evidence_policy.is_binding_valid f = ok true) :
    f.source = .Absent := by
  have hvalid := ((is_binding_valid_iff f).mp h).2
  rcases hvalid with ⟨hpr, _⟩ | ⟨_, hsrc⟩
  · rw [hev] at hpr
    cases hpr
  · exact hsrc

/-- `check_row` diagnoses violations in strict precedence order: unbound, failed, duplicate, then accept. -/
theorem check_row_order (is_row_bound passed inserted : Bool) :
    evidence_policy.check_row is_row_bound passed inserted = ok
      (if !is_row_bound then .Unbound
       else if !passed then .Failed
       else if !inserted then .Duplicate
       else .Accept) := by
  cases is_row_bound <;> cases passed <;> cases inserted <;> rfl

/-- `check_row` accepts a row iff it is bound, passed, and not a duplicate. -/
theorem check_row_accept_iff (is_row_bound passed inserted : Bool) :
    evidence_policy.check_row is_row_bound passed inserted = ok .Accept ↔
      is_row_bound = true ∧ passed = true ∧ inserted = true := by
  cases is_row_bound <;> cases passed <;> cases inserted <;> simp [evidence_policy.check_row]

/-- `check_execution_host` rejects unknown platforms first, then missing Linux, then missing macOS. -/
theorem check_execution_host_order (has_unknown has_linux has_macos : Bool) :
    evidence_policy.check_execution_host has_unknown has_linux has_macos = ok
      (if has_unknown then .UnknownPlatform
       else if !has_linux then .MissingLinux
       else if !has_macos then .MissingMacos
       else .Ok) := by
  cases has_unknown <;> cases has_linux <;> cases has_macos <;> rfl

/-- `check_execution_host` succeeds iff no unknown platform was seen and both Linux and macOS passed. -/
theorem check_execution_host_ok_iff (has_unknown has_linux has_macos : Bool) :
    evidence_policy.check_execution_host has_unknown has_linux has_macos = ok .Ok ↔
      has_unknown = false ∧ has_linux = true ∧ has_macos = true := by
  cases has_unknown <;> cases has_linux <;> cases has_macos <;> simp [evidence_policy.check_execution_host]

/-! ### The shards of `merge-group-tests`

`isValid` of `tools/xtask/specs/selection.qnt:323` requires `mergeGroupTestsOk`, and `verdict` rejects
a run without it as `"missing-merge-group-tests"` (`:93`). What makes the tests whole is
`invariant` of `tools/xtask/specs/boundary/merge_group_shards_boundary.qnt`: the shards are `1..N` for
one of the four numbers that `COUNTS` names, all of them passed, and the gate job behind them agreed.
Here the shards that passed are a set of numbers, and Rust gets its size and its highest member. -/

/-- The numbers of shards that `MERGE_GROUP_TEST_SHARDS` allows. -/
def allowedCounts : Finset Nat := {2, 4, 8, 16}

/-- `shards` are the shards of one of the allowed splits. -/
def wholeSplit (shards : Finset Nat) : Prop := ∃ count ∈ allowedCounts, shards = Finset.Icc 1 count

/-- What the evidence tells about the shards that passed. -/
structure SeenShards (shards : Finset Nat) (passed highest : Std.U8) : Prop where
  known : shards ⊆ Finset.Icc 1 16
  size : passed.val = shards.card
  top : highest.val = shards.sup id

/-- The number that a run with shard `highest` needs is the least allowed one that covers it. -/
theorem merge_group_shard_count_spec (highest : Std.U8) (inside : highest.val ≤ 16) :
    ∃ count, evidence_policy.merge_group_shard_count highest = ok count ∧
      count.val ∈ allowedCounts ∧ highest.val ≤ count.val ∧
      ∀ other ∈ allowedCounts, highest.val ≤ other → count.val ≤ other := by
  unfold evidence_policy.merge_group_shard_count allowedCounts
  repeat' split
  all_goals refine ⟨_, rfl, by simp, by scalar_tac, ?_⟩
  all_goals simp only [Finset.mem_insert, Finset.mem_singleton]
  all_goals scalar_tac

/-- As many shards as the split has, and none above its number, are all of its shards. -/
theorem whole_split_iff (shards : Finset Nat) (passed highest count : Std.U8)
    (seen : SeenShards shards passed highest)
    (needs : evidence_policy.merge_group_shard_count highest = ok count) :
    passed = count ↔ wholeSplit shards := by
  have top : highest.val ≤ 16 := by
    rw [seen.top]
    exact Finset.sup_le fun shard member => (Finset.mem_Icc.mp (seen.known member)).2
  obtain ⟨_, reads, allowed, covers, least⟩ := merge_group_shard_count_spec highest top
  simp only [needs, ok.injEq] at reads
  subst reads
  have within : shards ⊆ Finset.Icc 1 count.val := fun shard member => by
    have below := Finset.le_sup (f := id) member
    have := (Finset.mem_Icc.mp (seen.known member)).1
    rw [← seen.top] at below
    exact Finset.mem_Icc.mpr ⟨this, le_trans below covers⟩
  constructor
  · rintro rfl
    exact ⟨_, allowed, Finset.eq_of_subset_of_card_le within (by simp [seen.size])⟩
  · rintro ⟨own, member, rfl⟩
    have positive : 1 ≤ own := by
      simp only [allowedCounts, Finset.mem_insert, Finset.mem_singleton] at member
      scalar_tac
    have highestIs : highest.val = own := by
      rw [seen.top]
      exact le_antisymm (Finset.sup_le fun shard inside => (Finset.mem_Icc.mp inside).2)
        (Finset.le_sup (f := id) (Finset.mem_Icc.mpr ⟨positive, le_refl own⟩))
    have := least own member (le_of_eq highestIs)
    have size := seen.size
    simp only [Nat.card_Icc, Nat.add_sub_cancel] at size
    scalar_tac

/-- One of five answers, and the shards and jobs that give each. -/
theorem check_merge_group_tests_cases (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    let answer := evidence_policy.check_merge_group_tests unknown gate passed highest
    (unknown = true ∧ answer = ok .MalformedShard) ∨
      (unknown = false ∧ shards = ∅ ∧ ¬wholeSplit shards ∧ answer = ok .MissingAll) ∨
      (unknown = false ∧ shards ≠ ∅ ∧ ¬wholeSplit shards ∧ answer = ok .MissingShard) ∨
      (unknown = false ∧ shards ≠ ∅ ∧ wholeSplit shards ∧ gate = false ∧
        answer = ok .MissingGate) ∨
      (unknown = false ∧ shards ≠ ∅ ∧ wholeSplit shards ∧ gate = true ∧ answer = ok .Ok) := by
  have top : highest.val ≤ 16 := by
    rw [seen.top]
    exact Finset.sup_le fun shard member => (Finset.mem_Icc.mp (seen.known member)).2
  obtain ⟨count, reads, _⟩ := merge_group_shard_count_spec highest top
  have whole := whole_split_iff shards passed highest count seen reads
  have nothing : passed = 0#u8 ↔ shards = ∅ := by
    rw [← Finset.card_eq_zero, ← seen.size]
    scalar_tac
  have something : wholeSplit shards → shards ≠ ∅ := by
    rintro ⟨own, member, rfl⟩ empty
    simp only [allowedCounts, Finset.mem_insert, Finset.mem_singleton] at member
    rw [Finset.Icc_eq_empty_iff] at empty
    scalar_tac
  unfold evidence_policy.check_merge_group_tests
  cases unknown
  · by_cases zero : passed = 0#u8
    · simp_all
    · by_cases same : passed = count
      · cases gate <;> simp_all
      · simp_all
  · simp

/-- The run is accepted iff it names no unknown shard, the shards that passed are those of an allowed
split, and the gate job passed. -/
theorem check_merge_group_tests_ok_iff (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    evidence_policy.check_merge_group_tests unknown gate passed highest = ok .Ok ↔
      unknown = false ∧ wholeSplit shards ∧ gate = true := by
  rcases check_merge_group_tests_cases unknown gate shards passed highest seen with
    ⟨rfl, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, rfl, _⟩ | ⟨rfl, _, _, rfl, _⟩ <;>
    simp_all

/-- A run that names an unknown shard is malformed, whatever else passed. -/
theorem check_merge_group_tests_malformed_iff (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    evidence_policy.check_merge_group_tests unknown gate passed highest = ok .MalformedShard ↔
      unknown = true := by
  rcases check_merge_group_tests_cases unknown gate shards passed highest seen with
    ⟨rfl, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, rfl, _⟩ | ⟨rfl, _, _, rfl, _⟩ <;>
    simp_all

/-- Without any passed shard the whole job is missing. -/
theorem check_merge_group_tests_missing_all_iff (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    evidence_policy.check_merge_group_tests unknown gate passed highest = ok .MissingAll ↔
      unknown = false ∧ shards = ∅ := by
  rcases check_merge_group_tests_cases unknown gate shards passed highest seen with
    ⟨rfl, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, rfl, _⟩ | ⟨rfl, _, _, rfl, _⟩ <;>
    simp_all

/-- A shard is missing iff some passed and they are not those of an allowed split, also when the gate
job passed. -/
theorem check_merge_group_tests_missing_shard_iff (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    evidence_policy.check_merge_group_tests unknown gate passed highest = ok .MissingShard ↔
      unknown = false ∧ shards ≠ ∅ ∧ ¬wholeSplit shards := by
  rcases check_merge_group_tests_cases unknown gate shards passed highest seen with
    ⟨rfl, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, rfl, _⟩ | ⟨rfl, _, _, rfl, _⟩ <;>
    simp_all

/-- The gate job is missing iff nothing else is. -/
theorem check_merge_group_tests_missing_gate_iff (unknown gate : Bool) (shards : Finset Nat)
    (passed highest : Std.U8) (seen : SeenShards shards passed highest) :
    evidence_policy.check_merge_group_tests unknown gate passed highest = ok .MissingGate ↔
      unknown = false ∧ wholeSplit shards ∧ gate = false := by
  rcases check_merge_group_tests_cases unknown gate shards passed highest seen with
    ⟨rfl, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, _⟩ | ⟨rfl, _, _, rfl, _⟩ | ⟨rfl, _, _, rfl, _⟩ <;>
    simp_all

/-! ### The shards of `itf-mbt`

`isValid` of `tools/xtask/specs/selection.qnt:316` requires `"success"` of each of the four shards
(`:329-332`), and `verdict` rejects a run that skipped any of them as `"missing-itf-mbt"` (`:95`). The
spec has that one verdict for every incomplete matrix, and it has no shard outside the matrix. So the
split of the rejection has its own rules here, stated over the shard numbers `1..=4` and not over the
order of the branches in Rust: a run that names an unknown shard is malformed whatever else passed, a
run without any passed shard lacks the whole job, and every other rejection names the least shard that
did not pass. The least one exists and is unique, so the same evidence always gives the same report. -/

/-- The run is accepted iff it names no unknown shard and each of the four shards passed: the rule of
`isValid` in `tools/xtask/specs/selection.qnt:329-332`. -/
theorem check_itf_mbt_ok_iff (has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 : Bool) :
    evidence_policy.check_itf_mbt has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 = ok .Ok ↔
      has_unknown = false ∧ has_shard_1 = true ∧ has_shard_2 = true ∧ has_shard_3 = true ∧
        has_shard_4 = true := by
  cases has_unknown <;> cases has_shard_1 <;> cases has_shard_2 <;> cases has_shard_3 <;>
    cases has_shard_4 <;> simp [evidence_policy.check_itf_mbt]

/-- The run is malformed iff it names a shard that the matrix does not have, whichever shards passed. -/
theorem check_itf_mbt_malformed_iff
    (has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 : Bool) :
    evidence_policy.check_itf_mbt has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 =
        ok .MalformedShard ↔ has_unknown = true := by
  cases has_unknown <;> cases has_shard_1 <;> cases has_shard_2 <;> cases has_shard_3 <;>
    cases has_shard_4 <;> simp [evidence_policy.check_itf_mbt]

/-- The whole job is missing iff the run names no unknown shard and none of the four passed (cases 21
and 23 of `tools/xtask/specs/selection.qnt:225-230`). -/
theorem check_itf_mbt_missing_all_iff
    (has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 : Bool) :
    evidence_policy.check_itf_mbt has_unknown has_shard_1 has_shard_2 has_shard_3 has_shard_4 =
        ok .MissingAll ↔
      has_unknown = false ∧ has_shard_1 = false ∧ has_shard_2 = false ∧ has_shard_3 = false ∧
        has_shard_4 = false := by
  cases has_unknown <;> cases has_shard_1 <;> cases has_shard_2 <;> cases has_shard_3 <;>
    cases has_shard_4 <;> simp [evidence_policy.check_itf_mbt]

/-- Shard `k` is reported missing iff the run names no unknown shard, some shard passed, and `k` is the
least shard of the matrix that did not pass (cases 31, 32, 34 and 35 of
`tools/xtask/specs/selection.qnt:245-254`, each with one missing shard). -/
theorem check_itf_mbt_missing_shard_iff (has_unknown : Bool) (shardPassed : Nat → Bool) (k : Std.U8) :
    evidence_policy.check_itf_mbt has_unknown (shardPassed 1) (shardPassed 2) (shardPassed 3)
        (shardPassed 4) = ok (.MissingShard k) ↔
      has_unknown = false ∧ (∃ j ∈ [1, 2, 3, 4], shardPassed j = true) ∧ k.val ∈ [1, 2, 3, 4] ∧
        shardPassed k.val = false ∧ (∀ j, 1 ≤ j → j < k.val → shardPassed j = true) := by
  have named (n : Std.U8) : n = k ↔ k.val = n.val := by rw [eq_comm, UScalar.eq_equiv]
  cases has_unknown <;> cases h1 : shardPassed 1 <;> cases h2 : shardPassed 2 <;>
    cases h3 : shardPassed 3 <;> cases h4 : shardPassed 4 <;>
    simp [evidence_policy.check_itf_mbt, named, h1, h2, h3, h4]
  case false.true.true.true.true =>
    rintro (at_k | at_k | at_k | at_k) <;> simp [at_k, h1, h2, h3, h4]
  all_goals
    constructor
    · intro at_k
      simp only [at_k]
      refine ⟨by simp, by assumption, fun j low high => ?_⟩
      have below : j = 1 ∨ j = 2 ∨ j = 3 := by scalar_tac
      rcases below with rfl | rfl | rfl <;> simp_all
    · rintro ⟨inside, failed, least⟩
      rcases inside with at_k | at_k | at_k | at_k <;> simp_all

/-- `shard_index_valid` holds iff `total` and `index` are non-zero and `index.val ≤ total.val`. -/
theorem shard_index_valid_iff (index total : Std.U8) :
    evidence_policy.shard_index_valid index total = ok true ↔
      total ≠ 0#u8 ∧ index ≠ 0#u8 ∧ index.val ≤ total.val := by
  by_cases ht : total = 0#u8
  · simp [evidence_policy.shard_index_valid, ht]
  · by_cases hi : index = 0#u8
    · simp [evidence_policy.shard_index_valid, ht, hi]
    · simp [evidence_policy.shard_index_valid, ht, hi]

/-- `part_shards_complete` holds iff `declared_total ≠ 0`, `unique_count = declared_total`, and
every shard index `1..=declared_total` is present. -/
theorem part_shards_complete_iff (declared_total unique_count : Std.U8) (all_in_range : Bool) :
    evidence_policy.part_shards_complete declared_total unique_count all_in_range = ok true ↔
      declared_total ≠ 0#u8 ∧ unique_count = declared_total ∧ all_in_range = true := by
  by_cases hd : declared_total = 0#u8
  · simp [evidence_policy.part_shards_complete, hd]
  · by_cases hu : unique_count = declared_total
    · simp [evidence_policy.part_shards_complete, hd, hu]
    · simp [evidence_policy.part_shards_complete, hd, hu]

/-- The live Quint matrix is left unverified iff the run declares neither parts nor shards and shows no
live Quint job (`current.liveQuint == "none"` in `tools/xtask/specs/selection.qnt`). -/
theorem verifies_live_quint_iff (declared_parts declared_shards : Std.U8) (ran : Bool) :
    evidence_policy.verifies_live_quint declared_parts declared_shards ran = ok true ↔
      declared_parts ≠ 0#u8 ∨ declared_shards ≠ 0#u8 ∨ ran = true := by
  by_cases hp : declared_parts = 0#u8
  · by_cases hs : declared_shards = 0#u8
    · simp [evidence_policy.verifies_live_quint, hp, hs]
    · simp [evidence_policy.verifies_live_quint, hp, hs]
  · simp [evidence_policy.verifies_live_quint, hp]

/-- `check_quint_shards` succeeds iff both expected counts are non-zero, actual part and shard
counts match expected, and every part has a complete `1..=n` shard set. -/
theorem check_quint_shards_ok_iff
    (expected_parts actual_parts expected_shards actual_shards : Std.U8)
    (all_parts_complete : Bool) :
    evidence_policy.check_quint_shards expected_parts actual_parts expected_shards actual_shards all_parts_complete =
      ok .Ok ↔
      expected_parts ≠ 0#u8 ∧ actual_parts = expected_parts ∧
      expected_shards ≠ 0#u8 ∧ actual_shards = expected_shards ∧
      all_parts_complete = true := by
  by_cases hep : expected_parts = 0#u8
  · simp [evidence_policy.check_quint_shards, hep]
  · by_cases hap : actual_parts = expected_parts
    · by_cases hes : expected_shards = 0#u8
      · simp [evidence_policy.check_quint_shards, hep, hap, hes]
      · by_cases has : actual_shards = expected_shards
        · cases all_parts_complete <;> simp [evidence_policy.check_quint_shards, hep, hap, hes, has]
        · simp [evidence_policy.check_quint_shards, hep, hap, hes, has]
    · simp [evidence_policy.check_quint_shards, hep, hap]

/-- A live matrix that ran without being declared, or was declared without running, never passes. -/
theorem undeclared_or_absent_live_quint_rejected
    (declared_parts actual_parts declared_shards actual_shards : Std.U8) (complete : Bool)
    (h : (declared_parts = 0#u8 ∨ declared_shards = 0#u8) ∨
      (actual_parts = 0#u8 ∨ actual_shards = 0#u8)) :
    evidence_policy.check_quint_shards declared_parts actual_parts declared_shards actual_shards complete ≠
      ok .Ok := by
  intro hok
  obtain ⟨hp, hap, hs, has, _⟩ := (check_quint_shards_ok_iff _ _ _ _ _).mp hok
  subst hap
  subst has
  rcases h with (h | h) | (h | h) <;> contradiction

/-- Zero expected matrix parts is always rejected as `InvalidMatrixParts`. -/
theorem check_quint_shards_zero_parts_rejected
    (actual_parts expected_shards actual_shards : Std.U8) (all_parts_complete : Bool) :
    evidence_policy.check_quint_shards 0#u8 actual_parts expected_shards actual_shards all_parts_complete =
      ok .InvalidMatrixParts := by
  simp [evidence_policy.check_quint_shards]

/-- When parts match and are non-zero, zero expected shards is rejected as `InvalidShardCount`. -/
theorem check_quint_shards_zero_shards_rejected
    (expected_parts actual_shards : Std.U8) (all_parts_complete : Bool)
    (hep : expected_parts ≠ 0#u8) :
    evidence_policy.check_quint_shards expected_parts expected_parts 0#u8 actual_shards all_parts_complete =
      ok .InvalidShardCount := by
  simp [evidence_policy.check_quint_shards, hep]

/-- `docs-ci/hygiene` is retained iff the run is not a draft PR's first attempt
(matching `.github/workflows/docs-ci.yml`). -/
theorem retain_independent_docs_hygiene_iff
    (stage : evidence_policy.StageKind) (attempt : Std.U32) (website semantic : Bool) :
    evidence_policy.retain_independent .DocsHygiene stage attempt website semantic = ok true ↔
      ¬ (stage = .Draft ∧ attempt = 1#u32) := by
  cases stage with
  | Draft =>
    by_cases ha : attempt = 1#u32
    · simp [evidence_policy.retain_independent, ha]
    · simp [evidence_policy.retain_independent, ha]
  | Ready => simp [evidence_policy.retain_independent]
  | Group => simp [evidence_policy.retain_independent]
  | Unknown => simp [evidence_policy.retain_independent]

/-- On a draft PR's first attempt (`attempt = 1`), `docs-ci/hygiene` is excluded. -/
theorem retain_independent_draft_attempt_one_skips_hygiene (website semantic : Bool) :
    evidence_policy.retain_independent .DocsHygiene .Draft 1#u32 website semantic = ok false := by
  simp [evidence_policy.retain_independent]

/-- On any draft PR retry (`attempt ≠ 1`), `docs-ci/hygiene` is required. -/
theorem retain_independent_draft_retry_keeps_hygiene (attempt : Std.U32) (website semantic : Bool)
    (h : attempt ≠ 1#u32) :
    evidence_policy.retain_independent .DocsHygiene .Draft attempt website semantic = ok true := by
  simp [evidence_policy.retain_independent, h]

/-- `docs-ci/website` and `docs-ci/semantic` depend solely on their repository script presence flags. -/
theorem retain_independent_website_and_semantic
    (stage : evidence_policy.StageKind) (attempt : Std.U32) (website semantic : Bool) :
    evidence_policy.retain_independent .DocsWebsite stage attempt website semantic = ok website ∧
    evidence_policy.retain_independent .DocsSemantic stage attempt website semantic = ok semantic ∧
    evidence_policy.retain_independent .Other stage attempt website semantic = ok true :=
  ⟨rfl, rfl, rfl⟩

/-- Draft PRs retain only `BaseIdentity`, `DocsCheck`, and `FastGates` from required obligations
(never `QuintShardsStep`, `QuintPrChecks`, `ToolsGate`, or `ProductOnly`). -/
theorem retain_required_draft_iff (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind)
    (check_tools quint_pr_checks : Bool) :
    evidence_policy.retain_required kind route .Draft check_tools quint_pr_checks = ok true ↔
      kind = .BaseIdentity ∨ kind = .DocsCheck ∨ kind = .FastGates := by
  cases kind <;> simp [evidence_policy.retain_required]

/-- Non-docs `merge_group` runs drop PR-only, `QuintShardsStep`, and `QuintPrChecks` obligations, keeping only
`BaseIdentity`, `FastGates`, and `ToolsGate`. -/
theorem retain_required_group_non_docs_iff
    (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind)
    (check_tools quint_pr_checks : Bool) (h : route ≠ .Docs) :
    evidence_policy.retain_required kind route .Group check_tools quint_pr_checks = ok true ↔
      kind = .BaseIdentity ∨ kind = .FastGates ∨ kind = .ToolsGate := by
  cases route with
  | Docs => exact absurd rfl h
  | Tools => cases kind <;> simp [evidence_policy.retain_required]
  | Product => cases kind <;> simp [evidence_policy.retain_required]
  | Both => cases kind <;> simp [evidence_policy.retain_required]

/-- On a ready PR, `QuintShardsStep` is retained iff `check-tools` is selected. -/
theorem retain_required_ready_quint_shards_iff
    (route : evidence_policy.RouteKind) (check_tools quint_pr_checks : Bool) :
    evidence_policy.retain_required .QuintShardsStep route .Ready check_tools quint_pr_checks =
      ok check_tools :=
  rfl

/-- On a ready PR, `quint-pr-checks` is retained iff the change selects it. -/
theorem retain_required_ready_quint_pr_checks_iff
    (route : evidence_policy.RouteKind) (check_tools quint_pr_checks : Bool) :
    evidence_policy.retain_required .QuintPrChecks route .Ready check_tools quint_pr_checks =
      ok quint_pr_checks :=
  rfl

/-- Ready PRs retain `QuintShardsStep` iff `check_tools = true`, `QuintPrChecks` iff
`quint_pr_checks = true`, and every other required obligation unconditionally; docs-only `merge_group`
runs exclude both. -/
theorem retain_required_ready_and_docs_group
    (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind)
    (check_tools quint_pr_checks : Bool) :
    (evidence_policy.retain_required kind route .Ready check_tools quint_pr_checks = ok true ↔
      (kind = .QuintShardsStep → check_tools = true) ∧
      (kind = .QuintPrChecks → quint_pr_checks = true)) ∧
    (evidence_policy.retain_required kind .Docs .Group check_tools quint_pr_checks = ok true ↔
      kind ≠ .QuintShardsStep ∧ kind ≠ .QuintPrChecks) := by
  constructor
  · cases kind <;> cases check_tools <;> cases quint_pr_checks <;> simp [evidence_policy.retain_required]
  · cases kind <;> simp [evidence_policy.retain_required]

/-- Primary (run-scoped) checks never inherit the capture's `run` or `attempt`; omitted fields
resolve to `0`, which `is_bound` rejects. -/
theorem resolve_check_provenance_primary
    (capture_run : Std.U64) (capture_attempt : Std.U32)
    (has_run : Bool) (check_run : Std.U64)
    (has_attempt : Bool) (check_attempt : Std.U32) :
    evidence_policy.resolve_check_provenance
      .Primary capture_run capture_attempt has_run check_run has_attempt check_attempt =
    ok { run := if has_run then check_run else 0#u64,
         attempt := if has_attempt then check_attempt else 0#u32 } := by
  cases has_run <;> cases has_attempt <;> simp [evidence_policy.resolve_check_provenance]

/-- A primary check missing either `run` or `attempt` cannot satisfy `is_bound`, even when all other
binding fields match. -/
theorem resolve_check_provenance_primary_unverified_unbound
    (capture_run : Std.U64) (capture_attempt : Std.U32)
    (has_run : Bool) (check_run : Std.U64)
    (has_attempt : Bool) (check_attempt : Std.U32)
    (hmissing : has_run = false ∨ has_attempt = false)
    (eq : Bool) (ev : evidence_policy.EventKind) (st : evidence_policy.StageKind)
    (dist : Bool) (src : evidence_policy.SourceKind) :
    ∃ p : evidence_policy.ResolvedProvenance,
      evidence_policy.resolve_check_provenance
        .Primary capture_run capture_attempt has_run check_run has_attempt check_attempt = ok p ∧
      evidence_policy.is_bound ⟨eq, ev, st, p.run, p.attempt, dist, src⟩ = ok false := by
  cases has_run with
  | false =>
    refine ⟨⟨0#u64, if has_attempt then check_attempt else 0#u32⟩, ?_, ?_⟩
    · cases has_attempt <;> simp [evidence_policy.resolve_check_provenance]
    · cases eq <;> simp [evidence_policy.is_bound]
  | true =>
    cases has_attempt with
    | true =>
      rcases hmissing with h | h <;> cases h
    | false =>
      refine ⟨⟨check_run, 0#u32⟩, by simp [evidence_policy.resolve_check_provenance], ?_⟩
      cases eq with
      | false => simp [evidence_policy.is_bound]
      | true =>
        by_cases hzero : check_run = 0#u64
        · simp [evidence_policy.is_bound, hzero]
        · simp [evidence_policy.is_bound, hzero]

/-- An independent head-only check (neither `run` nor `attempt` supplied) inherits the capture's
`(run, attempt)` binding. -/
theorem resolve_check_provenance_independent_head_only
    (capture_run : Std.U64) (capture_attempt : Std.U32)
    (check_run : Std.U64) (check_attempt : Std.U32) :
    evidence_policy.resolve_check_provenance
      .Independent capture_run capture_attempt false check_run false check_attempt =
    ok { run := capture_run, attempt := capture_attempt } := by
  simp [evidence_policy.resolve_check_provenance]

/-- When either `run` or `attempt` is explicitly supplied on an independent check, both fields are
preserved verbatim (with any omitted field `0`) instead of overwritten with the capture's binding. -/
theorem resolve_check_provenance_independent_explicit_preserved
    (capture_run : Std.U64) (capture_attempt : Std.U32)
    (has_run : Bool) (check_run : Std.U64)
    (has_attempt : Bool) (check_attempt : Std.U32)
    (hexplicit : has_run = true ∨ has_attempt = true) :
    evidence_policy.resolve_check_provenance
      .Independent capture_run capture_attempt has_run check_run has_attempt check_attempt =
    ok { run := if has_run then check_run else 0#u64,
         attempt := if has_attempt then check_attempt else 0#u32 } := by
  rcases hexplicit with hr | ha
  · subst hr
    cases has_attempt <;> simp [evidence_policy.resolve_check_provenance]
  · subst ha
    cases has_run <;> simp [evidence_policy.resolve_check_provenance]

/-- The two-stage merge-group pipeline (`merge-group-preflight`, `syn_checker`, `merge-group-tests`)
is added iff the run is a non-docs `merge_group`. -/
theorem adds_merge_group_pipeline_iff
    (route : evidence_policy.RouteKind) (stage : evidence_policy.StageKind) :
    evidence_policy.adds_merge_group_pipeline route stage = ok true ↔
      stage = .Group ∧ route ≠ .Docs := by
  cases stage <;> cases route <;> simp [evidence_policy.adds_merge_group_pipeline]

/-! ### The two halves of the fast gates

`hasFastGatesCompanion` of `tools/xtask/specs/selection.qnt:78` counts `fast-gates` only beside a
successful `fast-gates-aislop` of the same head, run and attempt, and `isValid` (`:345-351`) requires it
of every route that runs the fast gates. Either half can come from a job, which always states its run
and attempt, or from a check run, which can lack them. Here a job and a check run are what GitHub
reports, with the missing numbers as `none`, and the rule is stated over these reports. Rust gets the
facts that `audit.rs` reads from them. -/

/-- A job, compared by name and head with the `fast-gates` row. -/
structure JobReport where
  named : Bool
  succeeded : Bool
  sameHead : Bool
  run : Std.U64
  attempt : Std.U32

/-- A check run, compared by name and head with the `fast-gates` row. -/
structure CheckReport where
  named : Bool
  succeeded : Bool
  sameHead : Bool
  run : Option Std.U64
  attempt : Option Std.U32

/-- The job is the other half of the `fast-gates` row of `run` and `attempt`. -/
def JobReport.Completes (job : JobReport) (run : Std.U64) (attempt : Std.U32) : Prop :=
  job.named = true ∧ job.succeeded = true ∧ job.sameHead = true ∧ job.run = run ∧ job.attempt = attempt

/-- The check run is the other half of the `fast-gates` row of `run` and `attempt`. -/
def CheckReport.Completes (check : CheckReport) (run : Std.U64) (attempt : Std.U32) : Prop :=
  check.named = true ∧ check.succeeded = true ∧ check.sameHead = true ∧
    check.run = some run ∧ check.attempt = some attempt

/-- The facts that `audit.rs` reads from a job. -/
def JobReport.facts (job : JobReport) : evidence_policy.CompanionFacts :=
  ⟨job.named, job.succeeded, job.sameHead, true, job.run, true, job.attempt⟩

/-- The facts that `audit.rs` reads from a check run: a missing number is `0` and marked as missing. -/
def CheckReport.facts (check : CheckReport) : evidence_policy.CompanionFacts :=
  ⟨check.named, check.succeeded, check.sameHead, check.run.isSome, check.run.getD 0#u64,
    check.attempt.isSome, check.attempt.getD 0#u32⟩

/-- `is_fast_gates_companion` gives a verdict on every input. -/
theorem is_fast_gates_companion_total
    (companion : evidence_policy.CompanionFacts) (run : Std.U64) (attempt : Std.U32) :
    ∃ b : Bool, evidence_policy.is_fast_gates_companion companion run attempt = ok b := by
  rcases companion with ⟨named, succeeded, sameHead, hasRun, companionRun, hasAttempt, companionAttempt⟩
  cases named <;> cases succeeded <;> cases sameHead <;> cases hasRun <;> cases hasAttempt <;>
    by_cases h : companionRun = run <;> simp [evidence_policy.is_fast_gates_companion, h]

/-- A job is accepted iff it is the other half: every other name, conclusion, head, run or attempt is
rejected. -/
theorem fast_gates_companion_job_iff (job : JobReport) (run : Std.U64) (attempt : Std.U32) :
    evidence_policy.is_fast_gates_companion job.facts run attempt = ok true ↔
      job.Completes run attempt := by
  rcases job with ⟨named, succeeded, sameHead, jobRun, jobAttempt⟩
  cases named <;> cases succeeded <;> cases sameHead <;> by_cases h : jobRun = run <;>
    simp [evidence_policy.is_fast_gates_companion, JobReport.facts, JobReport.Completes, h]

/-- A check run is accepted iff it is the other half. A run or attempt that it does not state matches
nothing, not even a row whose run or attempt is `0`. -/
theorem fast_gates_companion_check_iff (check : CheckReport) (run : Std.U64) (attempt : Std.U32) :
    evidence_policy.is_fast_gates_companion check.facts run attempt = ok true ↔
      check.Completes run attempt := by
  rcases check with ⟨named, succeeded, sameHead, checkRun, checkAttempt⟩
  cases named <;> cases succeeded <;> cases sameHead <;> cases checkRun with
  | none => simp [evidence_policy.is_fast_gates_companion, CheckReport.facts, CheckReport.Completes]
  | some stated =>
    cases checkAttempt <;> by_cases h : stated = run <;>
      simp [evidence_policy.is_fast_gates_companion, CheckReport.facts, CheckReport.Completes, h]

/-- A check run that lacks its run or attempt is rejected, whatever else it says. -/
theorem fast_gates_companion_unverified_check_rejected
    (check : CheckReport) (run : Std.U64) (attempt : Std.U32)
    (unverified : check.run = none ∨ check.attempt = none) :
    evidence_policy.is_fast_gates_companion check.facts run attempt = ok false := by
  obtain ⟨b, hb⟩ := is_fast_gates_companion_total check.facts run attempt
  cases b with
  | false => exact hb
  | true =>
    obtain ⟨_, _, _, hrun, hattempt⟩ := (fast_gates_companion_check_iff check run attempt).mp hb
    rcases unverified with h | h <;> simp_all

/-- The `fast-gates` row passes iff its own half passed and some job or some check run of the capture is
the other half. `companionJob` and `companionCheck` are what `audit.rs` finds in the two lists. -/
theorem fast_gates_passed_iff
    (gatesPassed companionJob companionCheck : Bool) (jobs : List JobReport) (checks : List CheckReport)
    (run : Std.U64) (attempt : Std.U32)
    (hjob : companionJob = true ↔
      ∃ job ∈ jobs, evidence_policy.is_fast_gates_companion job.facts run attempt = ok true)
    (hcheck : companionCheck = true ↔
      ∃ check ∈ checks, evidence_policy.is_fast_gates_companion check.facts run attempt = ok true) :
    evidence_policy.fast_gates_passed gatesPassed companionJob companionCheck = ok true ↔
      gatesPassed = true ∧
        ((∃ job ∈ jobs, job.Completes run attempt) ∨ ∃ check ∈ checks, check.Completes run attempt) := by
  simp only [fast_gates_companion_job_iff] at hjob
  simp only [fast_gates_companion_check_iff] at hcheck
  rw [← hjob, ← hcheck]
  cases gatesPassed <;> cases companionJob <;> cases companionCheck <;>
    simp [evidence_policy.fast_gates_passed]

/-- Without any job or check run beside it, `fast-gates` fails. -/
theorem fast_gates_without_companion_fails (gatesPassed : Bool) :
    evidence_policy.fast_gates_passed gatesPassed false false = ok false := by
  cases gatesPassed <;> rfl

end xtask_domain
