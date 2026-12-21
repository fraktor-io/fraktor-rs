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

/-- `check_merge_group_tests` rejects unknown shards first, reports `MissingAll` when neither shard
ran, reports the missing shard when only one ran, and accepts only when both shards passed. -/
theorem check_merge_group_tests_order (has_unknown has_shard_1 has_shard_2 : Bool) :
    evidence_policy.check_merge_group_tests has_unknown has_shard_1 has_shard_2 = ok
      (if has_unknown then .MalformedShard
       else if !has_shard_1 && !has_shard_2 then .MissingAll
       else if !has_shard_1 then .MissingShard1
       else if !has_shard_2 then .MissingShard2
       else .Ok) := by
  cases has_unknown <;> cases has_shard_1 <;> cases has_shard_2 <;> rfl

/-- `check_merge_group_tests` succeeds iff no unknown shard was seen and both shards 1 and 2 passed. -/
theorem check_merge_group_tests_ok_iff (has_unknown has_shard_1 has_shard_2 : Bool) :
    evidence_policy.check_merge_group_tests has_unknown has_shard_1 has_shard_2 = ok .Ok ↔
      has_unknown = false ∧ has_shard_1 = true ∧ has_shard_2 = true := by
  cases has_unknown <;> cases has_shard_1 <;> cases has_shard_2 <;> simp [evidence_policy.check_merge_group_tests]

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

/-- Draft PRs retain only `BaseIdentity`, `DocsCheck`, and `FastGates` from required obligations. -/
theorem retain_required_draft_iff (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind) :
    evidence_policy.retain_required kind route .Draft = ok true ↔
      kind = .BaseIdentity ∨ kind = .DocsCheck ∨ kind = .FastGates := by
  cases kind <;> simp [evidence_policy.retain_required]

/-- Non-docs `merge_group` runs drop PR-only obligations and keep `BaseIdentity`, `FastGates`, and `ToolsGate`. -/
theorem retain_required_group_non_docs_iff
    (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind)
    (h : route ≠ .Docs) :
    evidence_policy.retain_required kind route .Group = ok true ↔
      kind = .BaseIdentity ∨ kind = .FastGates ∨ kind = .ToolsGate := by
  cases route with
  | Docs => exact absurd rfl h
  | Tools => cases kind <;> simp [evidence_policy.retain_required]
  | Product => cases kind <;> simp [evidence_policy.retain_required]
  | Both => cases kind <;> simp [evidence_policy.retain_required]

/-- Ready PRs and docs-only `merge_group` runs retain every required obligation. -/
theorem retain_required_ready_and_docs_group
    (kind : evidence_policy.RequiredKind) (route : evidence_policy.RouteKind) :
    evidence_policy.retain_required kind route .Ready = ok true ∧
    evidence_policy.retain_required kind .Docs .Group = ok true :=
  ⟨rfl, rfl⟩

/-- The two-stage merge-group pipeline (`merge-group-preflight`, `syn_checker`, `merge-group-tests`)
is added iff the run is a non-docs `merge_group`. -/
theorem adds_merge_group_pipeline_iff
    (route : evidence_policy.RouteKind) (stage : evidence_policy.StageKind) :
    evidence_policy.adds_merge_group_pipeline route stage = ok true ↔
      stage = .Group ∧ route ≠ .Docs := by
  cases stage <;> cases route <;> simp [evidence_policy.adds_merge_group_pipeline]

end xtask_domain
