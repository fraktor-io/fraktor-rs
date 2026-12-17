/- Proofs about `fraktor-persistence-domain` (#940) against Apache Pekko v2.0.0 persistence semantics. -/
import PersistenceDomain.Types
import PersistenceDomain.Funs

namespace PersistenceDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_domain
open event_sourcing.sequence_nr event_sourcing.snapshot_selection_criteria event_sourcing.recovery
open event_sourcing.retention_criteria durable_state_revision

private theorem u64_saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- `SequenceNr::next` advances by exactly one and has no successor exactly at `u64::MAX`. -/
theorem sequence_nr_next_spec (s : SequenceNr) :
    SequenceNr.next s ⦃ r => (r = none ↔ s.raw.val = U64.max) ∧
      ∀ n, r = some n → n.raw.val = s.raw.val + 1 ∧ s.raw.val < n.raw.val ⦄ := by
  unfold SequenceNr.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec s.raw 1#u64
  cases h : U64.checked_add s.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
    scalar_tac
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
    refine ⟨by scalar_tac, ?_⟩
    intro n hn
    subst hn
    exact ⟨by scalar_tac, by scalar_tac⟩

/- A snapshot matches exactly within its inclusive bounds (`SnapshotProtocol.scala:189-191`). -/
theorem criteria_matches_spec (c : SnapshotSelectionCriteria) (s t : U64) :
    SnapshotSelectionCriteria.matches c s t ⦃ r =>
      r = true ↔ (c.min_sequence_nr.val ≤ s.val ∧ s.val ≤ c.max_sequence_nr.val ∧
        c.min_timestamp.val ≤ t.val ∧ t.val ≤ c.max_timestamp.val) ⦄ := by
  unfold SnapshotSelectionCriteria.matches
  split_ifs <;> simp only [WP.spec_ok, decide_eq_true_eq, Bool.false_eq_true, false_iff] <;>
    scalar_tac

/- `limit` lowers the sequence upper bound to `min(max, bound)` and keeps the other bounds. -/
theorem criteria_limit_spec (c : SnapshotSelectionCriteria) (bound : U64) :
    SnapshotSelectionCriteria.limit c bound ⦃ c' =>
      c'.max_sequence_nr.val = min c.max_sequence_nr.val bound.val ∧
      c'.max_timestamp = c.max_timestamp ∧ c'.min_sequence_nr = c.min_sequence_nr ∧
      c'.min_timestamp = c.min_timestamp ⦄ := by
  unfold SnapshotSelectionCriteria.limit SnapshotSelectionCriteria.new
  split_ifs <;> simp <;> scalar_tac

/- `NONE` matches no saved snapshot: saved snapshots carry a sequence number of at least `1`. -/
theorem none_criteria_matches_no_saved_snapshot (s t : U64) (hs : 0 < s.val) :
    (do let c ← SnapshotSelectionCriteria.NONE; SnapshotSelectionCriteria.matches c s t)
      ⦃ r => r = false ⦄ := by
  unfold SnapshotSelectionCriteria.NONE SnapshotSelectionCriteria.new SnapshotSelectionCriteria.matches
  have h : s.val ≠ 0 := by scalar_tac
  simp [h]

/- Recovery never loads a snapshot beyond its replay upper bound (`SnapshotStore.scala:55`). -/
theorem recovery_snapshot_within_replay_bound (r : Recovery) :
    Recovery.snapshot_criteria r ⦃ c =>
      ∀ bound, Recovery.to_sequence_nr r = ok bound → c.max_sequence_nr.val ≤ bound.val ⦄ := by
  cases r <;>
    simp only [Recovery.snapshot_criteria, Recovery.from_snapshot, Recovery.to_sequence_nr,
      SnapshotSelectionCriteria.LATEST, SnapshotSelectionCriteria.NONE,
      SnapshotSelectionCriteria.limit, SnapshotSelectionCriteria.new, bind_ok] <;>
    split_ifs <;> simp only [WP.spec_ok, ok.injEq] <;> intro bound hbound <;> subst hbound <;>
    scalar_tac

/- `Recovery::None` replays nothing and loads no saved snapshot (`PersistentActor.scala:112`);
`Recovery::Default` loads with `LATEST` and bounds neither replay length nor sequence. -/
theorem recovery_none_and_default_bounds :
    Recovery.to_sequence_nr Recovery.None = ok 0#u64 ∧
    Recovery.to_sequence_nr Recovery.Default = ok core.num.U64.MAX ∧
    Recovery.replay_max Recovery.Default = ok core.num.U64.MAX ∧
    Recovery.snapshot_criteria Recovery.None ⦃ c => c.max_sequence_nr.val = 0 ∧ c.max_timestamp.val = 0 ⦄ ∧
    Recovery.snapshot_criteria Recovery.Default ⦃ c =>
      c.max_sequence_nr.val = U64.max ∧ c.max_timestamp.val = U64.max ∧
      c.min_sequence_nr.val = 0 ∧ c.min_timestamp.val = 0 ⦄ := by
  refine ⟨rfl, rfl, rfl, ?_, ?_⟩ <;>
    simp [Recovery.snapshot_criteria, Recovery.from_snapshot, Recovery.to_sequence_nr,
      SnapshotSelectionCriteria.LATEST, SnapshotSelectionCriteria.NONE, SnapshotSelectionCriteria.new,
      SnapshotSelectionCriteria.limit, core.num.U64.MAX, U64.max_eq, U64.rMax]

/- `snapshot_every` rejects the zero counts Pekko's `require` rejects (`RetentionCriteriaImpl.scala:33-34`). -/
theorem snapshot_every_rejects_zero (n k : U64) (d : Bool) :
    RetentionCriteria.snapshot_every n k d ⦃ r =>
      (r = none ↔ (n.val = 0 ∨ k.val = 0)) ∧
      ∀ c, r = some c → c = RetentionCriteria.SnapshotEvery n k d ⦄ := by
  unfold RetentionCriteria.snapshot_every
  by_cases hn : n = 0#u64 <;> by_cases hk : k = 0#u64 <;> simp_all

/- An automatic snapshot is due exactly at the enabled multiples of `number_of_events`
(`RetentionCriteriaImpl.scala:36-37`). -/
theorem snapshot_when_spec (r : RetentionCriteria) (s : U64) :
    RetentionCriteria.snapshot_when r s ⦃ b =>
      b = true ↔ ∃ n k d, r = RetentionCriteria.SnapshotEvery n k d ∧ n.val ≠ 0 ∧ s.val % n.val = 0 ⦄ := by
  unfold RetentionCriteria.snapshot_when
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    by_cases hn : n = 0#u64
    · subst hn
      simp
    · have hv : n.val ≠ 0 := by scalar_tac
      simp [hv, core.num.U64.is_multiple_of, UScalar.is_multiple_of]

/- The retention deletion bound never exceeds the saved snapshot (`RetentionCriteriaImpl.scala:42-45`). -/
theorem delete_upper_never_beyond_snapshot (r : RetentionCriteria) (s : U64) :
    RetentionCriteria.delete_upper_sequence_nr r s ⦃ u => u.val ≤ s.val ⦄ := by
  unfold RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    simp only [lift, bind_ok]
    cases U64.checked_mul k n with
    | none => simp
    | some kept =>
      have := u64_saturating_sub_val s kept
      simp only [WP.spec_ok]
      scalar_tac

/- Deleting events after a snapshot never removes an event beyond it (`Running.scala:925-935`). -/
theorem events_to_delete_never_beyond_snapshot (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.events_to_delete r s only_one ⦃ res => ∀ u, res = some u → u.val ≤ s.val ⦄ := by
  unfold RetentionCriteria.events_to_delete RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
      try simp
    cases U64.checked_mul k n with
    | none => simp
    | some kept =>
      have := u64_saturating_sub_val s kept
      simp
      scalar_tac

/- Events are deleted only when retention is enabled with `delete_events_on_snapshot`. -/
theorem events_deleted_only_on_request (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.events_to_delete r s only_one ⦃ res =>
      res.isSome = true ↔ ∃ n k, r = RetentionCriteria.SnapshotEvery n k true ⦄ := by
  unfold RetentionCriteria.events_to_delete RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
      simp
    cases U64.checked_mul k n <;> simp

/- A write is accepted exactly for the stored revision plus one (`DurableStateUpdateStore.scala:50-63`). -/
theorem revision_accepts_only_successor (current proposed : DurableStateRevision) :
    DurableStateRevision.accepts current proposed ⦃ b =>
      b = true ↔ proposed.raw.val = current.raw.val + 1 ⦄ := by
  unfold DurableStateRevision.accepts
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac
  | some expected =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_true_eq]
    constructor
    · intro he
      subst he
      scalar_tac
    · intro hv
      exact UScalar.eq_of_val_eq (by scalar_tac)

/- A stale write, naming the stored revision or an older one, is rejected. -/
theorem revision_rejects_stale (current proposed : DurableStateRevision)
    (hstale : proposed.raw.val ≤ current.raw.val) :
    DurableStateRevision.accepts current proposed ⦃ b => b = false ⦄ := by
  unfold DurableStateRevision.accepts
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none => simp
  | some expected =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_false_iff_not]
    intro he
    subst he
    scalar_tac

/- The successor revision is strictly greater and is the one a write must name. -/
theorem revision_next_is_accepted (current : DurableStateRevision) :
    DurableStateRevision.next current ⦃ r =>
      ∀ n, r = some n → current.raw.val < n.raw.val ∧ DurableStateRevision.accepts current n = ok true ⦄ := by
  unfold DurableStateRevision.next
  simp only [lift, bind_ok]
  have hspec := U64.checked_add_bv_spec current.raw 1#u64
  cases h : U64.checked_add current.raw 1#u64 with
  | none => simp
  | some next_raw =>
    rw [h] at hspec
    simp only [WP.spec_ok]
    intro n hn
    cases hn
    refine ⟨by scalar_tac, ?_⟩
    simp [DurableStateRevision.accepts, lift, h]

end PersistenceDomain.Proofs
