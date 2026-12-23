/- Proofs about `fraktor-persistence-domain` (#940) against Apache Pekko v2.0.0 persistence semantics. -/
import PersistenceDomain.Types
import PersistenceDomain.Funs

namespace PersistenceDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_domain
open event_sourcing.sequence_nr event_sourcing.snapshot_selection_criteria event_sourcing.recovery
open event_sourcing.retention_criteria durable_state_revision persistence_mode
open at_least_once_delivery.delivery_window at_least_once_delivery.redelivery_policy
open effector.effector_phase effector.effector_event effector.command_decision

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

/- A saved snapshot deletes older ones at once only when no event is deleted, and keeps those of the
last `k` periods of `n` events (`Running.scala:936-943`). -/
theorem snapshots_after_save_spec (r : RetentionCriteria) (s : U64) (only_one : Bool) :
    RetentionCriteria.snapshots_to_delete_after_save r s only_one ⦃ res => ∀ u, res = some u →
      0 < u.val ∧ only_one = false ∧
        ∃ n k, r = RetentionCriteria.SnapshotEvery n k false ∧ u.val + k.val * n.val = s.val ⦄ := by
  unfold RetentionCriteria.snapshots_to_delete_after_save RetentionCriteria.delete_upper_sequence_nr
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    have hspec := U64.checked_mul_bv_spec k n
    cases d <;> cases only_one <;> simp only [lift, bind_ok, Bool.false_eq_true, ↓reduceIte]
    · cases h : U64.checked_mul k n with
      | none => simp
      | some kept =>
        rw [h] at hspec
        have := u64_saturating_sub_val s kept
        simp
        split <;> simp
        scalar_tac
    · cases U64.checked_mul k n <;> simp
    · simp
    · simp

/- Deleted events delete the snapshots below the last of them, and keep the one at it
(`Running.scala:1048-1066`). -/
theorem snapshots_after_events_spec (r : RetentionCriteria) (t : U64) (only_one : Bool) :
    RetentionCriteria.snapshots_to_delete_after_events r t only_one ⦃ res =>
      (∀ u, res = some u → u.val + 1 = t.val) ∧
      (res.isSome = true ↔ r ≠ RetentionCriteria.Disabled ∧ only_one = false ∧ 1 < t.val) ⦄ := by
  unfold RetentionCriteria.snapshots_to_delete_after_events
  cases r with
  | Disabled => simp
  | SnapshotEvery n k d =>
    cases only_one <;> simp only [Bool.false_eq_true, ↓reduceIte]
    · by_cases h : t ≤ 1#u64
      · simp [h]; scalar_tac
      · simp only [h, ↓reduceIte]
        step as ⟨i, hi⟩
        simp; scalar_tac
    · simp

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

/- Only `Persisted` writes the journal, every journal write is retained, and `Deferred` retains nothing. -/
theorem persistence_mode_write_spec (m : PersistenceMode) :
    (PersistenceMode.writes_journal m = ok true ↔ m = PersistenceMode.Persisted) ∧
    (PersistenceMode.retains_writes m = ok false ↔ m = PersistenceMode.Deferred) ∧
    (PersistenceMode.writes_journal m = ok true → PersistenceMode.retains_writes m = ok true) := by
  cases m <;> simp [PersistenceMode.writes_journal, PersistenceMode.retains_writes]

/- The window never counts more unconfirmed deliveries than it has issued. The count may exceed the
cap after a snapshot was restored with a lowered one. -/
def WindowInvariant (w : DeliveryWindow) : Prop :=
  w.unconfirmed.val ≤ w.last_delivery_id.val

/- A new window has issued nothing and satisfies the invariant. -/
theorem window_new_invariant (max : U64) :
    DeliveryWindow.new max ⦃ w =>
      WindowInvariant w ∧ w.last_delivery_id.val = 0 ∧ w.unconfirmed.val = 0 ⦄ := by
  simp [DeliveryWindow.new, WindowInvariant]

/- `restore` accepts a snapshot exactly when `unconfirmed` fits `last_delivery_id`, whatever the cap
is, and any restored window satisfies the window invariant (`AtLeastOnceDelivery.scala:371-377`). -/
theorem window_restore_spec (last unconfirmed max : U64) :
    DeliveryWindow.restore last unconfirmed max ⦃ r =>
      (r = none ↔ last.val < unconfirmed.val) ∧
      ∀ w, r = some w → WindowInvariant w ∧ w.last_delivery_id = last ∧
        w.unconfirmed = unconfirmed ∧ w.max_unconfirmed = max ⦄ := by
  unfold DeliveryWindow.restore WindowInvariant
  by_cases hlast : unconfirmed ≤ last
  · simp only [hlast, ↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, Option.some.injEq]
    refine ⟨by scalar_tac, ?_⟩
    intro w hw
    subst hw
    exact ⟨by scalar_tac, rfl, rfl, rfl⟩
  · simp only [hlast, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff,
      implies_true, and_true]
    scalar_tac

/- `deliver` refuses exactly at the cap or at the last id, and otherwise issues the id one above the
last one (`AtLeastOnceDelivery.scala:263-277`). -/
theorem deliver_spec (w : DeliveryWindow) :
    DeliveryWindow.deliver w ⦃ r =>
      (r = none ↔ (w.max_unconfirmed.val ≤ w.unconfirmed.val ∨ w.last_delivery_id.val = U64.max)) ∧
      ∀ w', r = some w' → w'.last_delivery_id.val = w.last_delivery_id.val + 1 ∧
        w'.unconfirmed.val = w.unconfirmed.val + 1 ∧ w'.max_unconfirmed = w.max_unconfirmed ⦄ := by
  unfold DeliveryWindow.deliver
  by_cases hcap : w.unconfirmed ≥ w.max_unconfirmed
  · simp only [hcap, ↓reduceIte, WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true,
      and_true]
    left
    scalar_tac
  · simp only [hcap, ↓reduceIte, lift, bind_ok]
    have hspec := U64.checked_add_bv_spec w.last_delivery_id 1#u64
    cases h : U64.checked_add w.last_delivery_id 1#u64 with
    | none =>
      rw [h] at hspec
      simp only [WP.spec_ok, true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
      right
      scalar_tac
    | some next =>
      rw [h] at hspec
      simp only
      step as ⟨ i, hi ⟩
      simp only [reduceCtorEq, false_iff, Option.some.injEq]
      refine ⟨by scalar_tac, ?_⟩
      intro w' hw'
      subst hw'
      exact ⟨by scalar_tac, by scalar_tac, rfl⟩

/- `deliver` keeps the window invariant and never goes over the cap. -/
theorem deliver_preserves_invariant (w w' : DeliveryWindow) (hw : WindowInvariant w)
    (h : DeliveryWindow.deliver w = ok (some w')) :
    WindowInvariant w' ∧ w'.unconfirmed.val ≤ w'.max_unconfirmed.val := by
  have hs := deliver_spec w
  rw [h] at hs
  simp only [WP.spec_ok, reduceCtorEq, false_iff] at hs
  have ⟨hl, hu, hm⟩ := hs.2 w' rfl
  have hcap := hs.1
  simp only [not_or, Nat.not_le] at hcap
  unfold WindowInvariant at *
  rw [hm]
  exact ⟨by scalar_tac, by scalar_tac⟩

/- `confirm` counts a delivery as confirmed only on the first confirm of an issued id; a duplicate or
unknown id leaves the window unchanged (`AtLeastOnceDelivery.scala:309-315`). -/
theorem confirm_spec (w : DeliveryWindow) (id : U64) (pending : Bool) :
    DeliveryWindow.confirm w id pending ⦃ r =>
      (r = none ↔ (pending = false ∨ id.val = 0 ∨ w.last_delivery_id.val < id.val ∨ w.unconfirmed.val = 0)) ∧
      ∀ w', r = some w' → w'.unconfirmed.val + 1 = w.unconfirmed.val ∧
        w'.last_delivery_id = w.last_delivery_id ∧ w'.max_unconfirmed = w.max_unconfirmed ⦄ := by
  unfold DeliveryWindow.confirm
  cases pending
  · simp
  · by_cases h0 : id = 0#u64
    · subst h0
      simp
    · by_cases hle : id ≤ w.last_delivery_id
      · by_cases hu : w.unconfirmed = 0#u64
        · simp only [ne_eq, h0, not_false_eq_true, bne_iff_ne, hle, ↓reduceIte, hu]
          simp
        · simp only [ne_eq, h0, not_false_eq_true, bne_iff_ne, hle, ↓reduceIte, hu]
          step as ⟨ i, hi ⟩
          simp only [reduceCtorEq, false_iff, Option.some.injEq]
          refine ⟨by scalar_tac, ?_⟩
          intro w' hw'
          subst hw'
          exact ⟨by scalar_tac, rfl, rfl⟩
      · simp only [ne_eq, h0, not_false_eq_true, bne_iff_ne, hle, ↓reduceIte, WP.spec_ok]
        simp only [true_iff, reduceCtorEq, false_imp_iff, implies_true, and_true]
        scalar_tac

/- A duplicate confirm is a no-op: once the caller's table dropped the id, confirming it again
returns `none`. -/
theorem confirm_is_idempotent (w : DeliveryWindow) (id : U64) :
    DeliveryWindow.confirm w id false = ok none := by
  simp [DeliveryWindow.confirm]

/- `confirm` keeps the window invariant. -/
theorem confirm_preserves_invariant (w w' : DeliveryWindow) (id : U64) (pending : Bool)
    (hw : WindowInvariant w) (h : DeliveryWindow.confirm w id pending = ok (some w')) :
    WindowInvariant w' := by
  have hs := confirm_spec w id pending
  rw [h] at hs
  simp only [WP.spec_ok] at hs
  have ⟨hu, hl, hm⟩ := hs.2 w' rfl
  unfold WindowInvariant at *
  rw [hl]
  scalar_tac

/- A delivery that was never sent is overdue at any time, and any other exactly when its interval has
passed since it was sent (`AtLeastOnceDelivery.scala:323-330`); a tick redelivers below the burst limit and warns at
exactly the configured attempt (`AtLeastOnceDelivery.scala:330-336`). -/
theorem redelivery_policy_spec (p : RedeliveryPolicy) (sent_at now n : U64) :
    RedeliveryPolicy.is_overdue p none now ⦃ b => b = true ⦄ ∧
    RedeliveryPolicy.is_overdue p (some sent_at) now ⦃ b =>
      b = true ↔ sent_at.val + p.redeliver_interval.val ≤ now.val ⦄ ∧
    RedeliveryPolicy.within_burst p n ⦃ b => b = true ↔ n.val < p.burst_limit.val ⦄ ∧
    RedeliveryPolicy.warns_at p n ⦃ b => b = true ↔ n = p.warn_after_attempts ⦄ := by
  refine ⟨by simp [RedeliveryPolicy.is_overdue], ?_, by simp [RedeliveryPolicy.within_burst], by simp [RedeliveryPolicy.warns_at]⟩
  unfold RedeliveryPolicy.is_overdue
  simp only [lift, bind_ok]
  have hspec := U64.checked_sub_bv_spec now p.redeliver_interval
  cases h : U64.checked_sub now p.redeliver_interval with
  | none =>
    rw [h] at hspec
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    scalar_tac
  | some deadline =>
    rw [h] at hspec
    simp only [WP.spec_ok, decide_eq_true_eq]
    scalar_tac

/- Phases where a stop was requested; once entered, no event leaves them. -/
def StopPending : EffectorPhase → Prop
  | .Recovering s | .Persisting s => s = true
  | .Ready => False
  | .Stopping | .Stopped => True

/- A write starts only from `Ready`, never during recovery or after a stop request. -/
theorem persist_starts_only_from_ready (p : EffectorPhase) :
    EffectorPhase.on_event p EffectorEvent.PersistStarted ⦃ r =>
      ∀ q, r = some q → p = EffectorPhase.Ready ∧ q = EffectorPhase.Persisting false ⦄ := by
  cases p <;> simp [EffectorPhase.on_event]

/- `Stopped` is terminal, and `Stopped` is reached only from `Stopping`. -/
theorem stopped_is_terminal (p : EffectorPhase) (e : EffectorEvent) :
    EffectorPhase.on_event EffectorPhase.Stopped e = ok none ∧
    EffectorPhase.on_event p e ⦃ r =>
      r = some EffectorPhase.Stopped → p = EffectorPhase.Stopping ∧ e = EffectorEvent.Terminated ⦄ := by
  cases p <;> cases e <;> simp [EffectorPhase.on_event] <;> split_ifs <;> simp

/- A requested stop is never forgotten: no event returns the effector to `Ready` or a new write. -/
theorem stop_request_is_kept (p : EffectorPhase) (e : EffectorEvent) (hp : StopPending p) :
    EffectorPhase.on_event p e ⦃ r => ∀ q, r = some q → StopPending q ⦄ := by
  cases p <;> cases e <;> simp_all [StopPending, EffectorPhase.on_event]

/- Only `Ready` handles commands; recovery and writes stash below the capacity and overflow at it;
a pending stop discards (`StashManagement.scala:43-72`, `Running.scala:758-765`). -/
theorem command_gate_spec (p : EffectorPhase) (n c : U64) :
    EffectorPhase.on_command p n c ⦃ d =>
      (d = CommandDecision.Handle ↔ p = EffectorPhase.Ready) ∧
      (d = CommandDecision.Stash → n.val < c.val) ∧
      (d = CommandDecision.Overflow → c.val ≤ n.val) ∧
      (d = CommandDecision.Discard ↔ StopPending p) ⦄ := by
  cases p <;> simp only [EffectorPhase.on_command, StopPending] <;> (try split_ifs) <;> simp_all

end PersistenceDomain.Proofs
